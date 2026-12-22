<?php
/**
 * Communicator 2 server: one process, one thread, many connections at once, using stream_select().
 *
 * Packages add calls with a static communicator2Handlers() method returning name => callable, or name => ['call' => callable,
 * 'localOnly' => true (only this PC may use it), 'receives' => true (it receives a stream of files: it returns a communicator2_sink)].
 * A handler that returns a Generator of pieces, such as communicator2_files::read($folder), sends a stream of files.
 *
 *   public static function communicator2Handlers():array{
 *       return ['get' => [self::class, 'get']];          // called as "deebee.get", with the request's arguments
 *   }
 *
 * and jobs with a static communicator2Tasks() method returning a list of
 *   ['type' => "startup" | "repeat" | "shutdown", 'call' => callable, 'interval' => seconds (for repeat)].
 *
 * A handler that is running can find out who called it with communicator2_server::context().
 * Handlers and tasks run inside the loop, so everything else waits while they run: keep them short,
 * and do long work a bit at a time or in another process.
 */
class communicator2_server{
    private static $listen = null;
    private static ?int $servingPort = null;
    /** @var array<int, communicator2_server_connection> */
    private static array $connections = [];
    private static int $count = 0;
    private static string $key = "";
    private static string $dir = "";
    private static string $name = "";
    private static int $maxConnections = 256;
    private static array $disabledCalls = [];
    private static array $localOnlyCalls = [];
    private static array $allowIps = [];
    private static array $denyIps = [];
    /** @var array<string, callable> */
    private static array $handlers = [];
    /** Handlers their package marked as only for this PC: name => true. */
    private static array $localOnlyHandlers = [];
    /** Handlers that receive a stream of files: name => true. */
    private static array $receivingHandlers = [];
    /** Wrong passwords by address: ip => list of times. */
    private static array $failures = [];
    /** Addresses turned away for too many wrong passwords: ip => until. */
    private static array $lockedUntil = [];
    private static int $idleTimeout = 3600;
    private static ?array $ownAddresses = null;
    private static array $lastRefused = [];
    private static string $encryption = "on";
    private static bool $encryptLocal = false;
    private const BUILT_IN_CALLS = ["ping", "server.info", "server.stop", "cli.command", "cli.commandOutput", "cli.eval", "files.list", "files.put", "files.get", "files.putFolder", "files.getFolder"];
    /** Wrong passwords from one address within LOCKOUT_SECONDS that get it turned away for LOCKOUT_SECONDS (never this PC). */
    private const LOCKOUT_FAILURES = 5;
    private const LOCKOUT_SECONDS = 600;
    private static array $tasks = [];
    private static bool $exit = false;
    private static ?communicator2_context $context = null;
    private static float $started = 0.0;

    public static function init():void{
        // 0.1.0 had no cli.eval and no localOnlyCalls: keep cli.eval turned off when updating from it.
        if(settings::isset('disabledCalls') && !settings::isset('localOnlyCalls')){
            $disabled = settings::read('disabledCalls');
            if(is_array($disabled) && !in_array("cli.eval", $disabled, true)){
                $disabled[] = "cli.eval";
                settings::set('disabledCalls', $disabled, true);
            }
        }

        $defaultSettings = [
            'autostart' => false,
            'ip' => "0.0.0.0",
            'port' => 8090,
            'filesDir' => "communicator2_server/files",
            'maxConnections' => 256,
            // Calls nobody can use. cli.eval runs any PHP code it's given (what v1 called runfunction), so it starts turned off.
            'disabledCalls' => ["cli.eval"],
            // Calls only this PC can use (this PC's own addresses, or code running inside the server).
            'localOnlyCalls' => ["server.stop", "cli.command", "cli.commandOutput", "cli.eval"],
            // IP addresses or ranges such as "192.168.1.0/24". If allowIps has any, only those (and this PC) can connect. denyIps are always turned away.
            'allowIps' => [],
            'denyIps' => [],
            // "on": encrypt connections from other PCs that ask for it, "required": turn away other PCs that don't, "off": never encrypt.
            // Needs the sodium extension on both PCs.
            'encryption' => "on",
            // Whether connections from this PC itself are encrypted too (nothing else can see them, so by default they aren't).
            'encryptLocal' => false,
            // Seconds before a connection with nothing going on is closed (0 for never). Clients connect again by themselves when they need to.
            'idleTimeout' => 3600,
        ];
        foreach($defaultSettings as $name => $value){
            if(!settings::isset($name) && !settings::set($name, $value)){
                mklog(2, "Failed to set default setting " . $name);
            }
        }

        $command = $GLOBALS['arguments']['command'] ?? null;
        $isServerWindow = is_string($command) && str_contains($command, "communicator2_server start");
        if(settings::read('autostart') === true && !$isServerWindow && !self::isRunning()){
            cmd::newWindow('php cli.php command "communicator2_server start" no-loop true');
        }
    }

    public static function command($line):void{
        $words = str_getcsv((string) $line, ' ', '"', "\\");
        $action = strtolower($words[0] ?? "");
        if($action === "start"){
            self::start();
        }
        elseif($action === "window"){
            if(self::isRunning()){
                echo "A server is already listening on port " . self::port() . "\n";
                return;
            }
            cmd::newWindow('php cli.php command "communicator2_server start" no-loop true');
        }
        elseif($action === "stop"){
            if(!class_exists('communicator2')){
                echo "The communicator2 package isn't loaded\n";
                return;
            }
            communicator2::call("server.stop", [], "127.0.0.1", self::port(), error: $error);
            echo $error === null ? "Stopping\n" : "Couldn't stop it: " . $error . "\n";
        }
        else{
            echo "communicator2_server start     Run the server in this window\n";
            echo "communicator2_server window    Run the server in a new window\n";
            echo "communicator2_server stop      Stop the server running on this PC\n";
        }
    }

    public static function port():int{
        $port = settings::read('port');
        return is_int($port) && $port > 0 && $port < 65536 ? $port : 8090;
    }

    public static function isRunning():bool{
        $sock = @fsockopen("127.0.0.1", self::port(), $errno, $errstr, 0.5);
        if($sock === false){
            return false;
        }
        fclose($sock);
        return true;
    }

    /** Who is calling, while a handler runs. Null outside a handler. */
    public static function context():?communicator2_context{
        return self::$context;
    }

    /** Asks the server to stop once the current call has been answered. */
    public static function stop():void{
        self::$exit = true;
    }

    /** Whether the server is running in this process (so code running inside it, such as a handler, can't connect to it and wait). */
    public static function isServing():bool{
        return self::$listen !== null;
    }

    /** The port the server is listening on in this process, or null if it isn't running in this process. */
    public static function servingPort():?int{
        return self::$servingPort;
    }

    /**
     * Runs a call on this server without a connection, for code running inside the server (a handler or task) calling its own PC.
     * A connection would wait for ever: the server can't answer it until the code that is waiting has finished.
     * communicator2::call() does this by itself when it is given this PC's address and the server's port.
     *
     * @param string|null $error Set to why it failed, or null if it worked.
     * @return mixed What the call returned, or null if it failed.
     */
    public static function runLocal(string $call, array $args=[], ?string &$error=null):mixed{
        $error = null;
        if(!self::isServing()){
            $error = "the server isn't running in this process";
            return null;
        }
        if(str_starts_with($call, "files.") || isset(self::$receivingHandlers[$call])){
            $error = $call . " needs a connection, so it can't be used on this PC's own server from inside it";
            return null;
        }
        $error = self::callRefused($call, true);
        if($error !== null){
            return null;
        }
        $response = self::dispatch($call, $args, new communicator2_context(self::$name, "in-process", true, 0, false, self::$context?->via ?? []));
        if(($response['result'] ?? null) instanceof Generator){
            $response = ['ok' => false, 'error' => $call . " sends a stream of files, which needs a connection"];
        }
        if(empty($response['ok'])){
            $error = (string) ($response['error'] ?? "the call failed without saying why");
            return null;
        }
        return $response['result'] ?? null;
    }

    /**
     * The servers a call made now from this process passes through: the ones the request being handled came through, then this one.
     * Calls made from inside the server carry it (as via), so a call that would come back to one of them is refused instead of waiting for ever.
     *
     * @return list<array{addrs: list<string>, port: int}> Empty when the server isn't running in this process.
     */
    public static function chain():array{
        if(!self::isServing()){
            return [];
        }
        return [...(self::$context?->via ?? []), ['addrs' => self::externalAddresses(), 'port' => self::$servingPort]];
    }

    /**
     * Whether a call from this process to $ip:$port would come back to a server that is waiting for it, so it would wait for ever.
     *
     * @return string|null Why not to make the call, or null if it's fine.
     */
    public static function loopsBack(string $ip, int $port):?string{
        $chain = self::chain();
        if($chain === []){
            return null;
        }
        $toThisPc = self::isThisPc($ip);
        $target = @inet_pton(trim($ip, "[]"));
        foreach($chain as $i => $server){
            if($server['port'] !== $port){
                continue;
            }
            $same = $toThisPc
                // On this PC: the server is this one (the last in the chain), or another on this PC (it has one of this PC's addresses).
                ? $i === count($chain) - 1 || array_intersect($server['addrs'], self::externalAddresses()) !== []
                : $target !== false && in_array($target, array_map(fn($address) => @inet_pton($address), $server['addrs']), true);
            if($same){
                $route = array_map(fn($server) => ($server['addrs'][0] ?? "this PC") . ":" . $server['port'], $chain);
                return "calling " . $ip . ":" . $port . " would wait for ever, as that server is waiting for this call (" . implode(" → ", $route) . " → " . $ip . ":" . $port . ")";
            }
        }
        return null;
    }

    /** This PC's addresses other than loopback ones, which is how other PCs reach it. */
    private static function externalAddresses():array{
        return array_values(array_filter(self::ownAddresses(), fn($address) => !str_starts_with($address, "127.") && $address !== "::1"));
    }

    /** The addresses of this PC's network interfaces, read once (again each time the server starts). */
    private static function ownAddresses():array{
        if(self::$ownAddresses === null){
            self::$ownAddresses = [];
            foreach(function_exists('net_get_interfaces') ? (net_get_interfaces() ?: []) : [] as $interface){
                foreach($interface['unicast'] ?? [] as $address){
                    if(isset($address['address']) && filter_var($address['address'], FILTER_VALIDATE_IP)){
                        self::$ownAddresses[] = $address['address'];
                    }
                }
            }
        }
        return self::$ownAddresses;
    }

    /** A via list from a request, kept only if it's well-formed. */
    private static function cleanVia(mixed $via):array{
        if(!is_array($via) || !array_is_list($via) || count($via) > 32){
            return [];
        }
        $clean = [];
        foreach($via as $server){
            if(!is_array($server) || !is_int($server['port'] ?? null) || !is_array($server['addrs'] ?? null)){
                return [];
            }
            $clean[] = ['addrs' => array_values(array_filter(array_slice($server['addrs'], 0, 64), fn($address) => is_string($address) && filter_var($address, FILTER_VALIDATE_IP) !== false)), 'port' => $server['port']];
        }
        return $clean;
    }

    /** Whether an IP address is this PC: a loopback address or one of its network interfaces' addresses. */
    public static function isThisPc(string $ip):bool{
        $ip = trim($ip, "[]");
        if($ip === "localhost" || str_starts_with($ip, "127.") || $ip === "::1"){
            return true;
        }
        $packed = @inet_pton($ip);
        foreach(self::ownAddresses() as $own){
            if($packed !== false && @inet_pton($own) === $packed){
                return true;
            }
        }
        return false;
    }

    // The loop

    public static function start():void{
        if(self::$listen !== null){
            mklog(2, "The server is already running in this process");
            return;
        }
        if(!class_exists('communicator2')){
            mklog(3, "The communicator2 package is needed to run the server");
            return;
        }

        $ip = settings::read('ip');
        $ip = is_string($ip) && filter_var($ip, FILTER_VALIDATE_IP) ? $ip : "0.0.0.0";
        $port = self::port();
        $dir = settings::read('filesDir');
        $dir = is_string($dir) && $dir !== "" ? $dir : "communicator2_server/files";
        if(!files::ensureFolder($dir)){
            mklog(3, "Couldn't create the files folder " . $dir);
            return;
        }
        $maxConnections = settings::read('maxConnections');
        $lists = [];
        foreach(['disabledCalls', 'localOnlyCalls', 'allowIps', 'denyIps'] as $setting){
            $value = settings::read($setting);
            $lists[$setting] = is_array($value) ? array_values(array_filter($value, 'is_string')) : [];
        }

        $context = stream_context_create(['socket' => ['backlog' => 64, 'so_reuseaddr' => true]]);
        $listen = @stream_socket_server("tcp://" . $ip . ":" . $port, $errno, $errstr, STREAM_SERVER_BIND | STREAM_SERVER_LISTEN, $context);
        if($listen === false){
            mklog(3, "Couldn't listen on " . $ip . ":" . $port . ": " . $errstr);
            return;
        }
        stream_set_blocking($listen, false);

        self::$listen = $listen;
        self::$servingPort = $port;
        self::$key = communicator2::key();
        self::$name = communicator2::getName();
        self::$dir = (string) realpath($dir);
        self::$maxConnections = is_int($maxConnections) && $maxConnections > 0 ? $maxConnections : 256;
        self::$disabledCalls = $lists['disabledCalls'];
        self::$localOnlyCalls = $lists['localOnlyCalls'];
        self::$allowIps = $lists['allowIps'];
        self::$denyIps = $lists['denyIps'];
        self::$ownAddresses = null;
        $encryption = settings::read('encryption');
        self::$encryption = in_array($encryption, ["on", "required", "off"], true) ? $encryption : "on";
        self::$encryptLocal = settings::read('encryptLocal') === true;
        $idleTimeout = settings::read('idleTimeout');
        self::$idleTimeout = is_int($idleTimeout) && $idleTimeout >= 0 ? $idleTimeout : 3600;
        if(self::$encryption !== "off" && !communicator2_frame::canEncrypt()){
            mklog(2, "The sodium extension isn't loaded, so connections can't be encrypted" . (self::$encryption === "required" ? " and other PCs can't connect (the encryption setting is required)" : ""));
        }
        self::$exit = false;
        self::$started = microtime(true);
        self::loadHandlers();

        // Ctrl+C (and on Linux, being told to stop) lets the shutdown tasks run.
        if(function_exists('sapi_windows_set_ctrl_handler')){
            @sapi_windows_set_ctrl_handler(fn() => self::stop());
        }
        if(function_exists('pcntl_signal')){
            pcntl_async_signals(true);
            pcntl_signal(SIGINT, fn() => self::stop());
            pcntl_signal(SIGTERM, fn() => self::stop());
        }
        @cli_set_process_title("Communicator2 server " . $port);

        echo cli_formatter::formatLine("Listening on " . $ip . ":" . $port . " as " . self::$name . ", " . count(self::$handlers) . " calls, encryption " . self::$encryption . (communicator2_frame::canEncrypt() ? "" : " (but sodium isn't loaded)"), "green");
        self::runTasks("startup");
        self::loop();
        self::shutdown();
    }

    private static function loop():void{
        while(!self::$exit){
            $now = microtime(true);
            $wait = self::secondsUntilNextTask();
            foreach(self::$connections as $c){
                self::pumpDownloads($c);
                if($c->closeAt > 0){
                    // A wrong password is answered a second later, so passwords can't be tried quickly.
                    if($now >= $c->closeAt){
                        $c->closeAt = 0;
                        self::fail($c, "wrong password");
                    }
                    else{
                        $wait = min($wait, $c->closeAt - $now);
                    }
                }
                elseif($c->state !== "ready" && $now - $c->opened > 10){
                    self::drop($c, "didn't finish the handshake within 10 seconds");
                }
                elseif(self::$idleTimeout > 0 && $c->state === "ready" && $c->uploads === [] && $c->downloads === [] && $c->queued === 0 && $now - $c->lastActive > self::$idleTimeout){
                    self::drop($c, "had nothing going on for " . self::$idleTimeout . " seconds");
                }
            }

            $read = [self::$listen];
            $write = [];
            foreach(self::$connections as $c){
                if(!$c->closing && $c->closeAt === 0.0){
                    $read[] = $c->sock;
                }
                if($c->queued > 0){
                    $write[] = $c->sock;
                }
            }
            $except = null;
            // Sleeps until a socket is ready, the next repeating task is due or a wrong password is to be answered (at most a second).
            if(@stream_select($read, $write, $except, (int) $wait, (int) (fmod($wait, 1) * 1000000)) === false){
                $read = [];
                $write = [];
            }

            foreach($read as $sock){
                if($sock === self::$listen){
                    self::accept();
                    continue;
                }
                $c = self::$connections[get_resource_id($sock)] ?? null;
                if($c !== null){
                    self::receive($c);
                }
            }
            foreach($write as $sock){
                $c = self::$connections[get_resource_id($sock)] ?? null;
                if($c !== null){
                    self::flush($c);
                }
            }

            self::runTasks("repeat");
        }
    }

    private static function shutdown():void{
        self::runTasks("shutdown");
        foreach(self::$connections as $c){
            $goodbye = communicator2_frame::frame(communicator2_frame::GOODBYE, communicator2_frame::FINAL, 0, ['error' => "the server is stopping"]);
            @fwrite($c->sock, $c->cipher === null ? $goodbye : $c->cipher->seal($goodbye));
            self::drop($c, "closed, the server is stopping");
        }
        @fclose(self::$listen);
        self::$listen = null;
        self::$servingPort = null;
        mklog(1, "Communicator2 server stopped");
    }

    // Handlers and tasks

    private static function loadHandlers():void{
        self::$handlers = [];
        self::$localOnlyHandlers = [];
        self::$receivingHandlers = [];
        self::$tasks = [];
        foreach(pkgmgr::getLoadedPackages() as $package => $version){
            if(method_exists($package, "communicator2Handlers")){
                $handlers = $package::communicator2Handlers();
                foreach(is_array($handlers) ? $handlers : [] as $name => $handler){
                    $call = $package . "." . $name;
                    // Either a callable, or ['call' => callable, 'localOnly' => bool].
                    $localOnly = false;
                    $receives = false;
                    if(is_array($handler) && array_key_exists('call', $handler)){
                        $localOnly = !empty($handler['localOnly']);
                        $receives = !empty($handler['receives']);
                        $handler = $handler['call'];
                    }
                    if(!is_string($name) || $name === "" || !is_callable($handler)){
                        mklog(2, $package . " gave a handler that isn't a name => callable");
                    }
                    elseif(in_array($call, self::BUILT_IN_CALLS, true)){
                        mklog(2, $package . " can't add " . $call . ", it's built in");
                    }
                    else{
                        self::$handlers[$call] = $handler;
                        if($localOnly){
                            self::$localOnlyHandlers[$call] = true;
                        }
                        if($receives){
                            self::$receivingHandlers[$call] = true;
                        }
                    }
                }
            }
            if(method_exists($package, "communicator2Tasks")){
                $tasks = $package::communicator2Tasks();
                foreach(is_array($tasks) ? $tasks : [] as $task){
                    $type = $task['type'] ?? null;
                    if(!in_array($type, ["startup", "repeat", "shutdown"], true) || !is_callable($task['call'] ?? null) || ($type === "repeat" && (!is_numeric($task['interval'] ?? null) || $task['interval'] <= 0))){
                        mklog(2, $package . " gave a task that isn't ['type' => startup/repeat/shutdown, 'call' => callable, 'interval' => seconds]");
                        continue;
                    }
                    self::$tasks[] = ['package' => $package, 'type' => $type, 'call' => $task['call'], 'interval' => (float) ($task['interval'] ?? 0), 'next' => microtime(true) + (float) ($task['interval'] ?? 0)];
                }
            }
        }
    }

    private static function runTasks(string $type):void{
        $now = microtime(true);
        foreach(self::$tasks as $i => $task){
            if($task['type'] !== $type || ($type === "repeat" && $task['next'] > $now)){
                continue;
            }
            try{
                ($task['call'])();
            }
            catch(Throwable $e){
                mklog(2, "A " . $type . " task of " . $task['package'] . " failed: " . $e->getMessage());
            }
            if($type === "repeat"){
                self::$tasks[$i]['next'] = microtime(true) + $task['interval'];
            }
        }
    }

    private static function secondsUntilNextTask():float{
        $wait = 1.0;
        $now = microtime(true);
        foreach(self::$tasks as $task){
            if($task['type'] === "repeat"){
                $wait = min($wait, max(0.0, $task['next'] - $now));
            }
        }
        return $wait;
    }

    // Connections

    private static function accept():void{
        $sock = @stream_socket_accept(self::$listen, 0, $peer);
        if($sock === false){
            return;
        }
        $ip = self::peerIp((string) $peer);
        if(($lockedUntil = self::$lockedUntil[$ip] ?? 0) > microtime(true)){
            @fclose($sock);
            return;
        }
        if(!self::ipAllowed($ip)){
            @fclose($sock);
            // Logged once a minute for each address, so something knocking all the time doesn't fill the log.
            if(microtime(true) - (self::$lastRefused[$ip] ?? 0) > 60){
                self::$lastRefused[$ip] = microtime(true);
                mklog(2, "Turned away a connection from " . $ip . " (the allowIps or denyIps setting)");
            }
            return;
        }
        if(count(self::$connections) >= self::$maxConnections){
            @fclose($sock);
            mklog(2, "Turned away a connection from " . $peer . ", there are already " . self::$maxConnections . " (the maxConnections setting)");
            return;
        }
        stream_set_blocking($sock, false);
        communicator2_frame::tuneSocket($sock);
        $c = new communicator2_server_connection();
        $c->sock = $sock;
        $c->number = ++self::$count;
        $c->peer = (string) $peer;
        $c->opened = microtime(true);
        $c->lastActive = $c->opened;
        self::$connections[get_resource_id($sock)] = $c;
        mklog(0, "#" . $c->number . " connected from " . $c->peer);
    }

    /** Reads whatever has arrived (never waits), then handles every whole frame in it. */
    private static function receive(communicator2_server_connection $c):void{
        $chunk = @fread($c->sock, 1048576);
        if($chunk === false || ($chunk === "" && feof($c->sock))){
            self::drop($c, "closed the connection");
            return;
        }
        if($chunk === ""){
            return;
        }
        $c->lastActive = microtime(true);
        $c->in .= $chunk;

        $pos = 0;
        $length = strlen($c->in);
        while(!$c->closing && isset(self::$connections[get_resource_id($c->sock)])){
            if($c->state === "preamble"){
                // A v1 client starts with the length of its message in digits, and waits: tell from the first byte.
                if($length - $pos >= 1 && $c->in[$pos] !== "C"){
                    self::drop($c, ctype_digit($c->in[$pos]) ? "looks like a v1 communicator client" : "didn't start with CM2");
                    return;
                }
                if($length - $pos < 4){
                    break;
                }
                $preamble = substr($c->in, $pos, 4);
                $pos += 4;
                if($preamble !== communicator2_frame::PREAMBLE){
                    self::drop($c, "didn't start with CM2");
                    return;
                }
                $c->state = "hello";
                continue;
            }
            if($length - $pos < communicator2_frame::HEADER_BYTES){
                break;
            }
            try{
                $header = communicator2_frame::header(substr($c->in, $pos, communicator2_frame::HEADER_BYTES));
            }
            catch(Throwable $e){
                self::fail($c, $e->getMessage());
                break;
            }
            $total = communicator2_frame::HEADER_BYTES + $header['meta'] + $header['body'] + ($c->cipher !== null ? communicator2_frame::SEAL_BYTES : 0);
            if($length - $pos < $total){
                break; // Not all of it has arrived yet.
            }
            try{
                if($c->cipher !== null){
                    $plain = $c->cipher->open(substr($c->in, $pos, communicator2_frame::HEADER_BYTES), substr($c->in, $pos + communicator2_frame::HEADER_BYTES, $total - communicator2_frame::HEADER_BYTES));
                    $metaJson = substr($plain, 0, $header['meta']);
                    $body = $header['body'] > 0 ? substr($plain, $header['meta']) : "";
                }
                else{
                    $metaJson = substr($c->in, $pos + communicator2_frame::HEADER_BYTES, $header['meta']);
                    $body = $header['body'] > 0 ? substr($c->in, $pos + communicator2_frame::HEADER_BYTES + $header['meta'], $header['body']) : "";
                }
            }
            catch(Throwable $e){
                self::fail($c, $e->getMessage());
                break;
            }
            $pos += $total;

            // A message whose metadata was split across frames: keep the pieces until the last one arrives.
            $partial = $c->partial[$header['id']] ?? null;
            if($partial !== null && $partial['type'] !== $header['type']){
                self::fail($c, "a split message was interrupted by another one");
                break;
            }
            if($header['flags'] & communicator2_frame::CONTINUED){
                $size = ($partial['size'] ?? 0) + strlen($metaJson);
                if($size > communicator2_frame::LARGEST_MESSAGE){
                    self::fail($c, "a message bigger than " . communicator2_frame::bytes(communicator2_frame::LARGEST_MESSAGE));
                    break;
                }
                $c->partial[$header['id']] = ['type' => $header['type'], 'parts' => [...($partial['parts'] ?? []), $metaJson], 'size' => $size];
                continue;
            }
            if($partial !== null){
                unset($c->partial[$header['id']]);
                $metaJson = implode("", [...$partial['parts'], $metaJson]);
            }
            try{
                self::handle($c, $header, communicator2_frame::meta($metaJson), $body);
            }
            catch(Throwable $e){
                self::fail($c, "bad frame: " . $e->getMessage());
            }
        }
        $c->in = $pos >= $length ? "" : substr($c->in, $pos);

        // Answers go out now rather than on the next pass through the loop.
        if($c->queued > 0 && isset(self::$connections[get_resource_id($c->sock)])){
            self::flush($c);
        }
    }

    private static function handle(communicator2_server_connection $c, array $header, array $meta, string $body):void{
        if($c->state === "hello"){
            if($header['type'] !== communicator2_frame::HELLO){
                self::fail($c, "expected HELLO");
                return;
            }
            $nonce = @hex2bin((string) ($meta['nonce'] ?? ""));
            if(!is_string($nonce) || strlen($nonce) !== 32 || ($meta['proto'] ?? null) !== communicator2_frame::VERSION){
                self::fail($c, "HELLO needs proto 2 and a 32-byte nonce");
                return;
            }
            $c->theirNonce = $nonce;
            $c->ownNonce = random_bytes(32);
            $c->name = substr((string) ($meta['name'] ?? ""), 0, 100);
            $c->maxFrame = min(communicator2_frame::MAX_FRAME, max(65536, (int) ($meta['maxFrame'] ?? communicator2_frame::MAX_FRAME)));

            // Encrypt if the client sent a public key, this PHP can, and the settings want it for this caller.
            $theirPublic = isset($meta['kx']) ? @hex2bin((string) $meta['kx']) : false;
            $theirPublic = is_string($theirPublic) && strlen($theirPublic) === 32 ? $theirPublic : null;
            $needsEncryption = !self::isThisPc(self::peerIp($c->peer)) || self::$encryptLocal;
            $encrypt = $theirPublic !== null && $needsEncryption && self::$encryption !== "off" && communicator2_frame::canEncrypt();
            if(!$encrypt && $needsEncryption && self::$encryption === "required"){
                mklog(2, "Turned away #" . $c->number . " from " . $c->peer . " (" . $c->name . "): it can't encrypt, and the encryption setting is required");
                self::fail($c, "this server only accepts encrypted connections, which need the sodium extension on both PCs");
                return;
            }
            $hello = [
                'proto' => communicator2_frame::VERSION,
                'name' => self::$name,
                'maxFrame' => communicator2_frame::MAX_FRAME,
                'nonce' => bin2hex($c->ownNonce),
            ];
            if($encrypt){
                $c->keypair = sodium_crypto_kx_keypair();
                $c->kx = $theirPublic . sodium_crypto_kx_publickey($c->keypair);
                $hello['kx'] = bin2hex(sodium_crypto_kx_publickey($c->keypair));
            }
            self::queue($c, communicator2_frame::frame(communicator2_frame::HELLO, communicator2_frame::FINAL, 0, $hello));
            $c->state = "auth";
            return;
        }

        if($c->state === "auth"){
            $proof = @hex2bin((string) ($meta['proof'] ?? ""));
            if($header['type'] !== communicator2_frame::AUTH || !is_string($proof) || !hash_equals(communicator2_frame::proof(self::$key, 'client', $c->theirNonce, $c->ownNonce, $c->kx), $proof)){
                $ip = self::peerIp($c->peer);
                mklog(2, "#" . $c->number . " from " . $c->peer . " (" . $c->name . ") used the wrong password");
                if(!self::isThisPc($ip)){
                    $now = microtime(true);
                    $recent = array_filter(self::$failures[$ip] ?? [], fn($time) => $now - $time < self::LOCKOUT_SECONDS);
                    $recent[] = $now;
                    self::$failures[$ip] = array_values($recent);
                    if(count($recent) >= self::LOCKOUT_FAILURES){
                        self::$lockedUntil[$ip] = $now + self::LOCKOUT_SECONDS;
                        unset(self::$failures[$ip]);
                        mklog(2, "Turning away " . $ip . " for " . (self::LOCKOUT_SECONDS / 60) . " minutes after " . self::LOCKOUT_FAILURES . " wrong passwords");
                    }
                }
                $c->closeAt = microtime(true) + 1;
                $c->state = "rejected";
                return;
            }
            // This AUTH goes out as it is; everything after it is sealed if the connection is encrypted.
            self::queue($c, communicator2_frame::frame(communicator2_frame::AUTH, communicator2_frame::FINAL, 0, ['proof' => bin2hex(communicator2_frame::proof(self::$key, 'server', $c->ownNonce, $c->theirNonce, $c->kx))]));
            if($c->kx !== ""){
                $c->cipher = communicator2_cipher::create("server", $c->keypair, substr($c->kx, 0, 32), self::$key, $c->theirNonce, $c->ownNonce);
                $c->keypair = "";
            }
            $c->state = "ready";
            mklog(0, "#" . $c->number . " is " . ($c->name === "" ? "unnamed" : $c->name) . ", password checked, " . ($c->cipher !== null ? "encrypted" : "not encrypted"));
            return;
        }

        match($header['type']){
            communicator2_frame::REQUEST => self::request($c, $header['id'], $header['flags'], $meta),
            communicator2_frame::DATA => self::data($c, $header['id'], $header['flags'], $meta, $body),
            communicator2_frame::GOODBYE => self::drop($c, "said goodbye"),
            default => self::fail($c, sprintf("unexpected frame type %02x", $header['type'])),
        };
    }

    private static function request(communicator2_server_connection $c, int $id, int $flags, array $meta):void{
        if($id === 0 || isset($c->uploads[$id]) || isset($c->downloads[$id])){
            self::fail($c, "request id " . $id . " is 0 or already in use");
            return;
        }
        $final = (bool) ($flags & communicator2_frame::FINAL);
        $call = $meta['call'] ?? null;
        $local = self::isThisPc(self::peerIp($c->peer));

        $error = is_string($call) ? self::callRefused($call, $local) : "no call given";
        $receives = in_array($call, ["files.put", "files.putFolder"], true) || isset(self::$receivingHandlers[$call]);
        if($error === null && !$final && !$receives){
            $error = $call . " doesn't take DATA frames";
        }
        if($error === null && $final && $receives){
            $error = $call . " needs DATA frames after it";
        }
        if($error !== null){
            // A request that isn't final has DATA frames on the way, which are thrown away.
            $final ? self::respond($c, $id, ['ok' => false, 'error' => $error]) : self::rejectUpload($c, $id, false, $error);
            return;
        }

        $args = $meta['args'] ?? [];
        if(!is_array($args)){
            $final ? self::respond($c, $id, ['ok' => false, 'error' => "args must be a JSON list or object"]) : self::rejectUpload($c, $id, false, "args must be a JSON list or object");
            return;
        }
        $context = new communicator2_context($c->name, $c->peer, $local, $c->number, $c->cipher !== null, self::cleanVia($meta['via'] ?? []));

        if($call === "files.list"){
            $files = [];
            foreach(scandir(self::$dir) ?: [] as $entry){
                $path = self::$dir . DIRECTORY_SEPARATOR . $entry;
                if(communicator2_frame::validName($entry) && is_file($path)){
                    $files[] = ['name' => $entry, 'size' => filesize($path)];
                }
                elseif(communicator2_frame::validName($entry) && is_dir($path)){
                    $files[] = ['name' => $entry, 'size' => null, 'folder' => true];
                }
            }
            self::respond($c, $id, ['ok' => true, 'files' => $files]);
        }
        elseif($call === "files.putFolder" || $call === "files.getFolder"){
            $name = $args[0] ?? $args['name'] ?? null;
            if(!communicator2_frame::validName($name)){
                $final ? self::respond($c, $id, ['ok' => false, 'error' => "invalid folder name"]) : self::rejectUpload($c, $id, false, "invalid folder name");
                return;
            }
            $folder = self::$dir . DIRECTORY_SEPARATOR . $name;
            if($call === "files.putFolder"){
                try{
                    $sink = new communicator2_folder_writer($folder, (bool) ($args[1] ?? $args['overwrite'] ?? true));
                }
                catch(Throwable $e){
                    self::rejectUpload($c, $id, false, $e->getMessage());
                    return;
                }
                $c->uploads[$id] = ['sink' => $sink, 'name' => $call . " " . $name, 'bytes' => 0, 'start' => microtime(true)];
            }
            elseif(!is_dir($folder)){
                self::respond($c, $id, ['ok' => false, 'error' => $name . " doesn't exist"]);
            }
            else{
                self::startStream($c, $id, communicator2_files::read($folder), $call . " " . $name);
            }
        }
        elseif($call === "files.put"){
            $name = $meta['name'] ?? null;
            $size = $meta['size'] ?? null;
            $path = communicator2_frame::validName($name) ? self::$dir . DIRECTORY_SEPARATOR . $name : null;
            $error = match(true){
                $final => "files.put needs DATA frames after it",
                $path === null => "invalid file name",
                !is_int($size) || $size < 0 => "invalid size",
                is_file($path) && empty($meta['overwrite']) => $name . " already exists",
                default => null,
            };
            $partPath = $path . "." . $c->number . "-" . $id . ".cm2part";
            $file = $error === null ? @fopen($partPath, "wb") : false;
            if($error === null && $file === false){
                $error = "couldn't create the file";
            }
            if($error !== null){
                self::rejectUpload($c, $id, $final, $error);
                return;
            }
            $c->uploads[$id] = ['file' => $file, 'part' => $partPath, 'path' => $path, 'name' => $name, 'size' => $size, 'received' => 0, 'hash' => hash_init('xxh128'), 'start' => microtime(true)];
        }
        elseif($call === "files.get"){
            $name = $meta['name'] ?? null;
            $path = communicator2_frame::validName($name) ? self::$dir . DIRECTORY_SEPARATOR . $name : null;
            $file = $path !== null && is_file($path) ? @fopen($path, "rb") : false;
            if($file === false){
                self::respond($c, $id, ['ok' => false, 'error' => $path === null ? "invalid file name" : $name . " doesn't exist"]);
                return;
            }
            $size = (int) fstat($file)['size'];
            // Not final: DATA frames follow, sent a few at a time by pumpDownloads() so other requests can go in between.
            self::respond($c, $id, ['ok' => true, 'size' => $size], false);
            $c->downloads[$id] = ['file' => $file, 'name' => $name, 'size' => $size, 'sent' => 0, 'hash' => hash_init('xxh128'), 'start' => microtime(true)];
        }
        elseif($receives){
            // The handler returns where the files go: a communicator2_sink.
            $response = self::dispatch($call, $args, $context);
            $sink = $response['result'] ?? null;
            if(empty($response['ok']) || !($sink instanceof communicator2_sink)){
                self::rejectUpload($c, $id, false, empty($response['ok']) ? (string) $response['error'] : $call . " didn't return somewhere to put the files");
                return;
            }
            $c->uploads[$id] = ['sink' => $sink, 'name' => $call, 'bytes' => 0, 'start' => microtime(true)];
        }
        else{
            $response = self::dispatch($call, $args, $context);
            if(($response['result'] ?? null) instanceof Generator){
                // The handler sends a stream of files.
                self::startStream($c, $id, $response['result'], $call);
                return;
            }
            self::respond($c, $id, $response);
        }
    }

    /** Starts sending a stream of files: a RESPONSE that isn't final now, then DATA frames from pumpDownloads(). */
    private static function startStream(communicator2_server_connection $c, int $id, Generator $stream, string $name):void{
        self::respond($c, $id, ['ok' => true, 'stream' => true], false);
        $c->downloads[$id] = ['stream' => $stream, 'name' => $name, 'sent' => 0, 'start' => microtime(true)];
    }

    /** Why a call can't be run by this caller, or null if it can. */
    private static function callRefused(string $call, bool $local):?string{
        foreach(self::$disabledCalls as $pattern){
            if(fnmatch($pattern, $call)){
                return $call . " is turned off on this PC";
            }
        }
        if(!$local){
            if(isset(self::$localOnlyHandlers[$call])){
                return $call . " can only be used from this PC";
            }
            foreach(self::$localOnlyCalls as $pattern){
                if(fnmatch($pattern, $call)){
                    return $call . " can only be used from this PC";
                }
            }
        }
        return null;
    }

    /**
     * Runs a call that doesn't involve files: a built-in one or a package's handler.
     *
     * @return array ['ok' => true, 'result'] or ['ok' => false, 'error'].
     */
    private static function dispatch(string $call, array $args, communicator2_context $context):array{
        // Saved and put back, as a handler can run another call here through runLocal().
        $previous = self::$context;
        self::$context = $context;
        try{
            if($call === "ping"){
                return ['ok' => true, 'result' => null];
            }
            if($call === "server.info"){
                return ['ok' => true, 'result' => [
                    'name' => self::$name,
                    'protocol' => communicator2_frame::VERSION,
                    'connections' => count(self::$connections),
                    'uptime' => (int) (microtime(true) - self::$started),
                    'encryption' => communicator2_frame::canEncrypt() ? self::$encryption : "off (the sodium extension isn't loaded)",
                    'thisCallEncrypted' => $context->encrypted,
                    'calls' => array_keys(self::$handlers),
                ]];
            }
            if($call === "server.stop"){
                mklog(1, "Stopping, asked by " . ($context->name !== "" ? $context->name : $context->peer));
                self::stop();
                return ['ok' => true, 'result' => null];
            }
            if($call === "cli.command" || $call === "cli.commandOutput"){
                $line = $args[0] ?? $args['line'] ?? null;
                if(!is_string($line) || trim($line) === ""){
                    return ['ok' => false, 'error' => $call . " needs the command line as its argument"];
                }
                if(strtolower(trim($line)) === "exit"){
                    return ['ok' => false, 'error' => "exit would end the server, use server.stop"];
                }
                mklog(1, "Running \"" . $line . "\" for " . ($context->name !== "" ? $context->name : $context->peer));
                $output = cli::run($line, $call === "cli.commandOutput");
                return ['ok' => true, 'result' => $call === "cli.commandOutput" ? (is_string($output) ? $output : "") : (bool) $output];
            }
            if($call === "cli.eval"){
                $code = $args[0] ?? $args['code'] ?? null;
                if(!is_string($code) || trim($code) === ""){
                    return ['ok' => false, 'error' => "cli.eval needs the code as its argument, such as \"time()\""];
                }
                return ['ok' => true, 'result' => eval("return " . $code . ";")];
            }
            if(isset(self::$handlers[$call])){
                return ['ok' => true, 'result' => (self::$handlers[$call])(...$args)];
            }
            return ['ok' => false, 'error' => "unknown call " . $call];
        }
        catch(Throwable $e){
            // A wrong argument type says where it was called from, which is this file: that part isn't useful to the caller.
            $error = preg_replace('/, called in .*$/s', '', $e->getMessage());
            mklog(2, $call . " failed for " . ($context->name !== "" ? $context->name : $context->peer) . ": " . $error);
            return ['ok' => false, 'error' => $error];
        }
        finally{
            self::$context = $previous;
        }
    }

    /** Answers with an error; the DATA frames already on their way for this request are thrown away. */
    private static function rejectUpload(communicator2_server_connection $c, int $id, bool $final, string $error):void{
        if(!$final){
            $c->uploads[$id] = ['discard' => true];
        }
        self::respond($c, $id, ['ok' => false, 'error' => $error]);
    }

    private static function data(communicator2_server_connection $c, int $id, int $flags, array $meta, string $body):void{
        $upload = $c->uploads[$id] ?? null;
        if($upload === null){
            self::fail($c, "DATA for request " . $id . ", which isn't an upload");
            return;
        }
        $final = (bool) ($flags & communicator2_frame::FINAL);
        if(!empty($upload['discard'])){
            if($final){
                unset($c->uploads[$id]);
            }
            return;
        }

        if(isset($upload['sink'])){
            try{
                if(!$final){
                    $upload['sink']->write($meta === [] ? null : $meta, $body);
                    $c->uploads[$id]['bytes'] += strlen($body);
                    return;
                }
                unset($c->uploads[$id]);
                if(isset($meta['error'])){
                    $upload['sink']->abort();
                    mklog(2, "#" . $c->number . " " . $upload['name'] . " was stopped by the sender: " . $meta['error']);
                    self::respond($c, $id, ['ok' => false, 'error' => "the sender stopped: " . $meta['error']]);
                    return;
                }
                $result = $upload['sink']->finish($meta);
                $seconds = microtime(true) - $upload['start'];
                mklog(1, "Received " . $upload['name'] . " from " . ($c->name === "" ? $c->peer : $c->name) . ", " . communicator2_frame::bytes($upload['bytes']) . " in " . number_format($seconds, 2) . " s (" . communicator2_frame::rate($upload['bytes'], $seconds) . ")");
                self::respond($c, $id, ['ok' => true, 'result' => $result]);
            }
            catch(Throwable $e){
                $upload['sink']->abort();
                mklog(2, "#" . $c->number . " " . $upload['name'] . " failed: " . $e->getMessage());
                self::rejectUpload($c, $id, $final, $e->getMessage());
                if($final){
                    unset($c->uploads[$id]);
                }
            }
            return;
        }

        $upload['received'] += strlen($body);
        $error = null;
        if($upload['received'] > $upload['size']){
            $error = "more data than the size given";
        }
        elseif(fwrite($upload['file'], $body) !== strlen($body)){
            $error = "couldn't write to disk";
        }
        else{
            hash_update($upload['hash'], $body);
        }

        if($error === null && !$final){
            $c->uploads[$id] = $upload;
            return;
        }

        fclose($upload['file']);
        $hash = "";
        if($error === null){
            $hash = hash_final($upload['hash']);
            if($upload['received'] !== $upload['size']){
                $error = "got " . $upload['received'] . " of " . $upload['size'] . " bytes";
            }
            elseif(!hash_equals((string) ($meta['xxh128'] ?? ""), $hash)){
                $error = "the file didn't arrive intact (hash mismatch)";
            }
            else{
                if(is_file($upload['path'])){
                    @unlink($upload['path']);
                }
                if(!@rename($upload['part'], $upload['path'])){
                    $error = "couldn't rename the finished file";
                }
            }
        }
        if($error !== null){
            @unlink($upload['part']);
            mklog(2, "#" . $c->number . " upload of " . $upload['name'] . " failed: " . $error);
            self::rejectUpload($c, $id, $final, $error);
            if($final){
                unset($c->uploads[$id]);
            }
            return;
        }

        unset($c->uploads[$id]);
        $seconds = microtime(true) - $upload['start'];
        mklog(1, "Received " . $upload['name'] . " from " . ($c->name === "" ? $c->peer : $c->name) . ", " . communicator2_frame::bytes($upload['size']) . " in " . number_format($seconds, 2) . " s (" . communicator2_frame::rate($upload['size'], $seconds) . ")");
        self::respond($c, $id, ['ok' => true, 'size' => $upload['size'], 'xxh128' => $hash]);
    }

    /** Queues the next DATA frames of each download, keeping at most about two frames waiting to be sent. */
    private static function pumpDownloads(communicator2_server_connection $c):void{
        foreach(array_keys($c->downloads) as $id){
            while($c->queued < 2 * $c->maxFrame && isset($c->downloads[$id])){
                $download = $c->downloads[$id];
                if(isset($download['stream'])){
                    self::pumpStream($c, $id, $download);
                    continue;
                }
                $length = min($c->maxFrame - communicator2_frame::DATA_META_ROOM, $download['size'] - $download['sent']);
                $data = $length > 0 ? fread($download['file'], $length) : "";
                if(!is_string($data) || strlen($data) !== $length){
                    fclose($download['file']);
                    unset($c->downloads[$id]);
                    self::respond($c, $id, ['ok' => false, 'error' => "couldn't read the file"]);
                    break;
                }
                hash_update($download['hash'], $data);
                $download['sent'] += $length;
                $final = $download['sent'] >= $download['size'];
                self::queue($c, communicator2_frame::frame(communicator2_frame::DATA, $final ? communicator2_frame::FINAL : 0, $id, $final ? ['xxh128' => hash_final($download['hash'])] : null, $data));
                if($final){
                    fclose($download['file']);
                    unset($c->downloads[$id]);
                    $seconds = microtime(true) - $download['start'];
                    mklog(1, "Sent " . $download['name'] . " to " . ($c->name === "" ? $c->peer : $c->name) . ", " . communicator2_frame::bytes($download['size']) . " in " . number_format($seconds, 2) . " s (" . communicator2_frame::rate($download['size'], $seconds) . ")");
                }
                else{
                    $c->downloads[$id] = $download;
                }
            }
        }
    }

    /** Queues a response. A result too big or not JSON-able becomes an error, so the caller always gets an answer. */
    /** Queues the next piece of a stream of files, or the final frame once it has ended (or failed). */
    private static function pumpStream(communicator2_server_connection $c, int $id, array $download):void{
        $stream = $download['stream'];
        try{
            if($stream->valid()){
                $piece = $stream->current();
                $meta = is_array($piece['meta'] ?? null) && $piece['meta'] !== [] ? $piece['meta'] : null;
                $body = (string) ($piece['body'] ?? "");
                $frame = communicator2_frame::frame(communicator2_frame::DATA, 0, $id, $meta, $body);
                if(strlen($frame) - communicator2_frame::HEADER_BYTES > $c->maxFrame){
                    throw new communicator2_exception("a piece of the stream is bigger than one frame");
                }
                self::queue($c, $frame);
                $c->downloads[$id]['sent'] += strlen($body);
                $stream->next();
                return;
            }
            $end = $stream->getReturn();
            unset($c->downloads[$id]);
            self::queue($c, communicator2_frame::frame(communicator2_frame::DATA, communicator2_frame::FINAL, $id, is_array($end) ? $end : ['bytes' => $download['sent']]));
            $seconds = microtime(true) - $download['start'];
            mklog(1, "Sent " . $download['name'] . " to " . ($c->name === "" ? $c->peer : $c->name) . ", " . communicator2_frame::bytes($download['sent']) . " in " . number_format($seconds, 2) . " s (" . communicator2_frame::rate($download['sent'], $seconds) . ")");
        }
        catch(Throwable $e){
            // Tells the receiver to throw away what it got; the connection carries on.
            unset($c->downloads[$id]);
            mklog(2, "#" . $c->number . " " . $download['name'] . " stopped: " . $e->getMessage());
            self::queue($c, communicator2_frame::frame(communicator2_frame::DATA, communicator2_frame::FINAL, $id, ['error' => $e->getMessage()]));
        }
    }

    private static function respond(communicator2_server_connection $c, int $id, array $meta, bool $final=true):void{
        try{
            // Split across frames if it's big (up to communicator2_frame::LARGEST_MESSAGE).
            $frames = communicator2_frame::frames(communicator2_frame::RESPONSE, $final ? communicator2_frame::FINAL : 0, $id, $meta, "", $c->maxFrame);
        }
        catch(Throwable $e){
            $error = "The result couldn't be sent: " . $e->getMessage();
            mklog(2, "Couldn't answer request " . $id . " of #" . $c->number . ": " . $error);
            $frames = [communicator2_frame::frame(communicator2_frame::RESPONSE, communicator2_frame::FINAL, $id, ['ok' => false, 'error' => $error])];
        }
        foreach($frames as $frame){
            self::queue($c, $frame);
        }
    }

    private static function queue(communicator2_server_connection $c, string $frame):void{
        if($c->cipher !== null){
            $frame = $c->cipher->seal($frame);
        }
        $c->out[] = $frame;
        $c->queued += strlen($frame);
    }

    /** Writes as much as the socket takes right now (never waits). */
    private static function flush(communicator2_server_connection $c):void{
        while($c->out !== []){
            $written = @fwrite($c->sock, $c->out[0]);
            if($written === false){
                self::drop($c, "couldn't be written to");
                return;
            }
            if($written === 0){
                return;
            }
            $c->queued -= $written;
            $c->lastActive = microtime(true);
            if($written < strlen($c->out[0])){
                $c->out[0] = substr($c->out[0], $written);
                return;
            }
            array_shift($c->out);
        }
        if($c->closing){
            self::drop($c, "was closed after an error");
        }
    }

    /** Tells the other side why, then closes once that has been sent. */
    private static function fail(communicator2_server_connection $c, string $error):void{
        mklog(0, "#" . $c->number . " error: " . $error);
        self::queue($c, communicator2_frame::frame(communicator2_frame::GOODBYE, communicator2_frame::FINAL, 0, ['error' => $error]));
        $c->closing = true;
    }

    private static function drop(communicator2_server_connection $c, string $why):void{
        foreach($c->uploads as $upload){
            if(isset($upload['sink'])){
                $upload['sink']->abort();
            }
            elseif(empty($upload['discard'])){
                @fclose($upload['file']);
                @unlink($upload['part']);
            }
        }
        foreach($c->downloads as $download){
            if(isset($download['file'])){
                @fclose($download['file']);
            }
        }
        unset(self::$connections[get_resource_id($c->sock)]);
        @fclose($c->sock);
        mklog(0, "#" . $c->number . " " . $why . ", " . count(self::$connections) . " open");
    }

    /** The IP address from "192.168.1.30:55223" or "[::1]:55223". */
    private static function peerIp(string $peer):string{
        $colon = strrpos($peer, ":");
        return trim($colon === false ? $peer : substr($peer, 0, $colon), "[]");
    }

    private static function ipAllowed(string $ip):bool{
        foreach(self::$denyIps as $rule){
            if(self::ipMatches($ip, $rule)){
                return false;
            }
        }
        if(self::$allowIps === [] || self::isThisPc($ip)){
            return true;
        }
        foreach(self::$allowIps as $rule){
            if(self::ipMatches($ip, $rule)){
                return true;
            }
        }
        return false;
    }

    /** Whether an address matches "192.168.1.30" or a range such as "192.168.1.0/24" (IPv6 too). */
    private static function ipMatches(string $ip, string $rule):bool{
        [$network, $bits] = str_contains($rule, "/") ? explode("/", $rule, 2) : [$rule, null];
        $address = @inet_pton($ip);
        $network = @inet_pton(trim($network));
        if($address === false || $network === false || strlen($address) !== strlen($network)){
            return false;
        }
        $bits = $bits === null ? strlen($address) * 8 : (int) $bits;
        if($bits < 0 || $bits > strlen($address) * 8){
            return false;
        }
        $bytes = intdiv($bits, 8);
        if(substr($address, 0, $bytes) !== substr($network, 0, $bytes)){
            return false;
        }
        $rest = $bits % 8;
        if($rest === 0){
            return true;
        }
        $mask = (0xFF << (8 - $rest)) & 0xFF;
        return (ord($address[$bytes]) & $mask) === (ord($network[$bytes]) & $mask);
    }
}

/** One client's connection to the server: its buffers, where it is in the handshake, and its transfers in progress. */
final class communicator2_server_connection{
    /** @var resource */
    public $sock;
    public int $number = 0;
    public string $peer = "";
    public string $name = "";
    public string $state = "preamble"; // preamble, hello, auth, ready
    public string $in = "";
    /** @var list<string> */
    public array $out = [];
    public int $queued = 0;
    public bool $closing = false;
    public float $opened = 0.0;
    public float $lastActive = 0.0;
    /** When a connection that used the wrong password is to be answered and closed (0 otherwise). */
    public float $closeAt = 0.0;
    public string $ownNonce = "";
    public string $theirNonce = "";
    public int $maxFrame = 2097152;
    /** Both public keys (the client's then this server's) when the connection is to be encrypted, otherwise "". */
    public string $kx = "";
    /** This server's throwaway key pair for the connection, until the encryption keys have been worked out. */
    public string $keypair = "";
    public ?communicator2_cipher $cipher = null;
    public array $uploads = [];
    public array $downloads = [];
    /** Messages split across frames that are still arriving, by request id. */
    public array $partial = [];
}

/** Who sent the request a handler is running for, from communicator2_server::context(). */
final class communicator2_context{
    public function __construct(
        /** The name the other PC gave (its communicator2 name setting). It proved it knows the password, but the name itself isn't checked. */
        public readonly string $name,
        /** Its address and port, such as "192.168.1.30:55223". */
        public readonly string $peer,
        /** Whether it's on this PC. */
        public readonly bool $local,
        /** The connection's number, as in the server's log (0 for code running inside the server). */
        public readonly int $connection,
        /** Whether the request came over an encrypted connection. */
        public readonly bool $encrypted = false,
        /** The servers the request came through before this one (see communicator2_server::chain()). */
        public readonly array $via = []
    ){}
}
