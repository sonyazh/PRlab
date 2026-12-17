# Laboratory Work 4: A Message Broker

This folder contains Part 1, Tasks 1-3 of the lab. It has
three console programs, built using C#'s `HttpListener` and `HttpClient`.
The HTTP broker API uses JSON, and its open subscriber response is a stream
of newline-delimited JSON messages.

## Run locally

Open three terminals in this folder.

1. Start the broker:

   ```powershell
   dotnet run --project Broker -- http://localhost:5050/ data publishers.example.json
   ```

2. Start a subscriber:

   ```powershell
   dotnet run --project Subscriber -- http://localhost:5050 grades
   ```

3. Start a publisher and type messages:

   ```powershell
   dotnet run --project Publisher -- http://localhost:5050 grades teacher teacher-dev-token
   ```

The subscriber prints each message as it arrives. Start more publisher or
subscriber terminals to check that multiple clients can use the same topic.
Press Ctrl+C to stop a program.

The broker also exposes `GET /topics`, which lists topic names and message
counts. Messages are persisted in the broker's `data` directory, which is
created relative to the broker's working directory. To use another directory,
pass it as the second broker argument:

```powershell
dotnet run --project Broker -- http://localhost:5050/ C:\broker-data
```

Stop and restart the broker with the same data directory to verify that topic
message counts and IDs continue. Each topic is saved to a temporary file first,
then atomically moved into place.

## Publisher tokens

The broker reads publisher credentials from the third argument. The example
file contains development-only tokens; create a private `publishers.json` for
your own tokens and pass that path instead. Each entry names a publisher and
the topics that publisher may use. A valid token must also publish with its
configured publisher name as `sender`.

```json
[
  {
    "token": "replace-with-your-token",
    "publisher": "teacher",
    "topics": ["grades"]
  }
]
```

The broker returns `401 Unauthorized` with `WWW-Authenticate: Bearer` if the
token is missing or unknown, and `403 Forbidden` when a known publisher tries
an unapproved topic (or sends a different publisher name).

## Part 2: gRPC

The gRPC version uses the shared contract in `Grpc\Protos\broker.proto`. It
implements publish, live subscribe streams, topic listing, persistent topic
files, and Bearer-token checks.

Open three terminals in the `Lab4Broker` folder:

1. Start the gRPC broker:

   ```powershell
   dotnet run --project Grpc\GrpcBroker -- 5001 grpc-data publishers.example.json
   ```

2. Subscribe to a topic:

   ```powershell
   dotnet run --project Grpc\GrpcSubscriber -- http://localhost:5001 grades
   ```

3. Publish messages:

   ```powershell
   dotnet run --project Grpc\GrpcPublisher -- http://localhost:5001 grades teacher teacher-dev-token
   ```

List topics and message counts with:

```powershell
dotnet run --project Grpc\GrpcPublisher -- --list http://localhost:5001
```

The gRPC broker saves messages in `grpc-data` by default (or the data
directory supplied as its second argument). Restart it with the same directory
to verify that messages and IDs persist.

### Connect computers on the same network

The gRPC broker listens on **all network interfaces** on port `5001`, not just
localhost. Run the broker on one computer, find that computer's IPv4 address
with `ipconfig`, then replace `localhost` in the publisher and subscriber
commands on the other computers with that address, for example:

```powershell
dotnet run --project Grpc\GrpcSubscriber -- http://192.168.1.23:5001 grades
dotnet run --project Grpc\GrpcPublisher -- http://192.168.1.23:5001 grades teacher teacher-dev-token
```

Allow inbound TCP port `5001` for the **Private** network profile in Windows
Defender Firewall on the broker computer. Keep all computers on the same
trusted private network. This lab uses unencrypted HTTP/2, so Bearer tokens and
messages are not encrypted in transit; do not expose the port to the internet
or use these example tokens on an untrusted network.

For the Part 1 HTTP demo across computers, start its broker with a wildcard
listener prefix such as `http://+:5050/`. On Windows, if that prefix has not
already been reserved, register it once from an elevated PowerShell window:

```powershell
netsh http add urlacl url=http://+:5050/ user="$env:USERDOMAIN\$env:USERNAME"
```

Then allow inbound TCP port `5050` through the same private-network firewall
rule. Use the broker computer's IPv4 address in the HTTP publisher and
subscriber commands.
