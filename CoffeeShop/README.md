# Coffee Shop - Laboratory Work 2

## Build

```powershell
dotnet build CoffeeShop/CoffeeShop.csproj -c Release
```

## Task 1

Start the server:

```powershell
dotnet run --project CoffeeShop/CoffeeShop.csproj -c Release -- server --port 9000
```

Start a client in another terminal:

```powershell
dotnet run --project CoffeeShop/CoffeeShop.csproj -c Release -- client --address 127.0.0.1 --port 9000
```

Commands:

```text
MENU
ORDER coffee=2;tea=1
QUIT
```

For `ORDER` and `DELIVER`, use `product=quantity` pairs separated by semicolons with no
spaces around the semicolons (for example, `ORDER coffee=2;tea=1`).

## Protocol

Messages are newline-delimited UTF-8 text. For example:

```text
MENU
ORDER coffee=2;tea=1
ACCEPTED order=1 preparation=11
READY order=1
```

## Task 2

The server accepts clients continuously and creates a separate thread for each connection.
One worker thread is created for each logical processor. Accepted orders enter a shared FIFO
queue, and workers take them in arrival order. The stock is protected by a `lock`, so two
clients cannot take the same last product.

To test concurrency, start the server, then open several separate client terminals:

```powershell
dotnet run --project CoffeeShop/CoffeeShop.csproj -c Release -- client --address 127.0.0.1 --port 9000
```

## Task 3

Start a provider in a separate terminal:

```powershell
dotnet run --project .\CoffeeShop\CoffeeShop.csproj -c Release -- client --address 127.0.0.1 --port 9000 --provider
```

The provider registers with `PROVIDER` automatically and can deliver stock:

```text
DELIVER coffee=20;tea=10
```

Only one provider connection can be registered at a time. A second connection receives
`ERROR provider already connected`; it does not replace the active provider.

When a stock value falls below 5, the server sends `ALERT` to the connected provider.
If no provider is connected, the alert is kept and sent when the provider registers.

A normal client cannot deliver:

```text
DELIVER coffee=20
ERROR only the provider can deliver
```

## Task 4

Disconnecting a client cancels its unfinished orders and returns their reserved stock.
Workers wait on a cancellation signal, so an order being prepared stops promptly. A client
that disconnects after its order is ready does not receive a stock refund. Provider
disconnects do not stop the shop.

Malformed UTF-8 and messages longer than 4096 bytes receive an error; the bad connection
then closes without affecting other clients. The client receives server messages on a
background thread and exits when the server connection is lost. Each accepted connection
uses TCP keepalive (10 seconds idle, 2-second probe interval, 3 retries) to help detect
silent network failures; detection time depends on the operating system and network.

Run the socket integration tests with:

```powershell
dotnet test CoffeeShop.Tests/CoffeeShop.Tests.csproj -c Release
```
