# communicator2_server
The server for Communicator 2 (see the `communicator2` package). One process handles many connections at once, so a slow transfer or a waiting client doesn't hold up anyone else's requests.

# Commands
- **communicator2_server start**: Runs the server in this window.
- **communicator2_server window**: Runs the server in a new window.
- **communicator2_server stop**: Stops the server running on this PC. Only connections from this PC can stop it.

# Settings
- **autostart**: Starts the server in a new window when PHP-CLI starts, if one isn't already running. Default false.
- **ip** / **port**: Where to listen. Default 0.0.0.0 and 8090.
- **filesDir**: The folder for the built-in file calls. Default `communicator2_server/files`.
- **maxConnections**: Default 256.
- **disabledCalls**: Calls nobody can use. Default `["cli.eval"]`.
- **localOnlyCalls**: Calls only this PC can use. Default `["server.stop", "cli.command", "cli.commandOutput", "cli.eval"]`.
- **allowIps**: If this has any entries, only those addresses (and this PC) can connect. Default empty (anyone with the password).
- **denyIps**: Addresses that are always turned away. Default empty.
- **encryption**: `"on"` encrypts connections from other PCs that ask for it, `"required"` also turns away other PCs that don't, and `"off"` never encrypts. Default `"on"`. Needs the sodium extension on both PCs (see the communicator2 package).
- **encryptLocal**: Whether connections from this PC itself are encrypted too. Default false, since nothing else can see them.
- **idleTimeout**: Seconds before a connection with nothing going on is closed. Default 3600, 0 for never. Clients connect again by themselves when they next need to.

After a wrong password, the server waits a second before answering, so passwords can't be tried quickly. After 5 wrong passwords within 10 minutes, the address is turned away for 10 minutes. This PC is never turned away.

`disabledCalls` and `localOnlyCalls` take call names, and can use `*`, such as `"mcservers.*"`. `allowIps` and `denyIps` take addresses or ranges, such as `"192.168.1.30"` or `"192.168.1.0/24"` (IPv6 works too).

A caller counts as this PC if it connects from a loopback address or one of this PC's own network addresses, or if it's code running inside the server.

The password is the `communicator2` package's (`communicator2 password`).

# Built-in calls
- **ping**
- **server.info**: The name, uptime, number of connections, encryption setting, whether this call came encrypted, and the calls on offer.
- **server.stop**: Only from this PC by default.
- **cli.command** `[line]`: Runs a PHP-CLI command, like typing it into this PC's window, and returns whether it worked. Only from this PC by default. `exit` is refused, use `server.stop`.
- **cli.commandOutput** `[line]`: The same, but returns what the command printed.
- **cli.eval** `[code]`: Runs a piece of PHP and returns its value, like v1's `runfunction`. Turned off by default, and only from this PC once it's on. Prefer a handler: PHP keeps the text of every piece of code it evaluates until the process ends.
- **files.list**, **files.put**, **files.get**: Only in `filesDir`, with plain file names.
- **files.putFolder** `[name, overwrite]` and **files.getFolder** `[name]`: A folder (by name) in `filesDir`, with everything in it.

# Adding calls from a package
Give the package's class a static `communicator2Handlers()` method. Each call is named after the package, so a `get` in deebee is `deebee.get`:

```php
public static function communicator2Handlers():array{
    return [
        'get' => [self::class, 'get'],                 // deebee.get
        'set' => [self::class, 'set'],                 // deebee.set
        'whoAsked' => fn() => communicator2_server::context()->name,
        'wipe' => ['call' => [self::class, 'wipe'], 'localOnly' => true],   // deebee.wipe, only from this PC
    ];
}
```

How handlers are run:
- A handler gets the request's arguments as they were sent: a list for positional ones, or names => values for named ones. PHP checks their types against the function's own parameter types, and a wrong type comes back to the caller as an error.
- What a handler returns goes back as JSON, up to 256 MB (split across frames when it's big), with binary strings handled automatically (see the communicator2 README for what can be sent).
- An exception a handler throws goes back to the caller as the error.
- While a handler runs, `communicator2_server::context()` says who called: `name`, `peer` (address:port, or `in-process`), `local` (whether it's this PC), `connection` and `encrypted`.
- A handler can call other PCs with `communicator2::call()`. A call that would come back to a server waiting for it (A → B → A) fails at once with an error showing the route, instead of waiting for the timeout (see the communicator2 README). `communicator2_server::context()->via` lists the servers a request came through.
- A handler (or task) can call this PC's own server with `communicator2::call()` as usual. It's run directly rather than over a connection, which would wait for ever, because the server can't answer until the handler has finished. `communicator2_server::runLocal($call, $args, $error)` does the same thing explicitly. File calls and `communicator2::connect()` to its own server can't work from inside it, so they fail straight away with an error saying why.

## Sending and receiving files
A handler that returns a generator of pieces sends a stream of files. `communicator2_files::read()` makes one from a folder, reading the files as they're sent:

```php
'moveSend' => fn(string $server) => communicator2_files::read(mcservers::serverDir($server)),
```

A handler marked `'receives' => true` receives a stream of files. It returns where they go: a `communicator2_sink`, usually a `communicator2_folder_writer`.

```php
'moveReceive' => ['call' => fn(string $server) => new communicator2_folder_writer(mcservers::serverDir($server)), 'receives' => true],
```

Check the arguments in these handlers like any others. The paths inside a stream are checked (relative, nothing outside the folder), but which folder to use is up to the handler. A generator can also be written by hand: yield `['meta' => ..., 'body' => ...]` pieces as described in the communicator2 README.

While a stream is being sent or received, other requests are still answered in between its pieces.

## Jobs
Jobs go in a static `communicator2Tasks()` method:

```php
public static function communicator2Tasks():array{
    return [
        ['type' => "startup", 'call' => [self::class, 'start']],
        ['type' => "repeat", 'interval' => 10, 'call' => [self::class, 'flush']],
        ['type' => "shutdown", 'call' => [self::class, 'close']],
    ];
}
```

Handlers and tasks run inside the loop, so every other connection waits while one runs. Keep them short. Do long work a bit at a time in a repeat task, or in another process that reports back as a client.
