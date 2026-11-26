using System.Net;
using System.Net.Sockets;
using System.Numerics;
using System.Text;

namespace CoffeeShop;

public static class Program
{
    public static void Main(string[] args)
    {
        if (args.Length == 0)
        {
            PrintUsage();
            return;
        }

        try
        {
            if (args[0].Equals("server", StringComparison.OrdinalIgnoreCase))
            {
                int port = GetIntOption(args, "--port", 9000);
                new CoffeeShopServer(port).Run();
            }
            else if (args[0].Equals("client", StringComparison.OrdinalIgnoreCase))
            {
                string address = GetOption(args, "--address", "127.0.0.1");
                int port = GetIntOption(args, "--port", 9000);
                bool provider = args.Any(arg => arg.Equals("--provider", StringComparison.OrdinalIgnoreCase));
                new CoffeeShopClient(address, port, provider).Run();
            }
            else
            {
                PrintUsage();
            }
        }
        catch (Exception exception)
        {
            Console.WriteLine($"ERROR: {exception.Message}");
        }
    }

    private static void PrintUsage()
    {
        Console.WriteLine("Usage:");
        Console.WriteLine("  CoffeeShop server --port 9000");
        Console.WriteLine("  CoffeeShop client --address 127.0.0.1 --port 9000");
        Console.WriteLine("  CoffeeShop client --address 127.0.0.1 --port 9000 --provider");
    }

    private static string GetOption(string[] args, string name, string fallback)
    {
        for (int i = 1; i < args.Length - 1; i++)
        {
            if (args[i].Equals(name, StringComparison.OrdinalIgnoreCase))
                return args[i + 1];
        }

        return fallback;
    }

    private static int GetIntOption(string[] args, string name, int fallback)
    {
        string value = GetOption(args, name, fallback.ToString());
        return int.TryParse(value, out int port) ? port : fallback;
    }
}

internal sealed class ShopState
{
    private readonly object stockLock = new();
    private readonly Random random = new();
    private readonly Dictionary<string, BigInteger> stock;

    public ShopState()
    {
        stock = new Dictionary<string, BigInteger>(StringComparer.OrdinalIgnoreCase)
        {
            ["coffee"] = random.Next(10, 51),
            ["tea"] = random.Next(10, 51),
            ["croissant"] = random.Next(10, 51)
        };
    }

    public string GetMenu()
    {
        lock (stockLock)
            return $"MENU coffee={stock["coffee"]} tea={stock["tea"]} croissant={stock["croissant"]}";
    }

    public bool TryTakeProducts(Dictionary<string, int> quantities, out string stockStatus)
    {
        lock (stockLock)
        {
            foreach (var item in quantities)
            {
                if (!stock.TryGetValue(item.Key, out BigInteger available) || available < item.Value)
                {
                    stockStatus = GetMenuLocked();
                    return false;
                }
            }

            foreach (var item in quantities)
                stock[item.Key] -= item.Value;

            stockStatus = GetMenuLocked();
            return true;
        }
    }

    public string AddProducts(Dictionary<string, int> quantities)
    {
        lock (stockLock)
        {
            foreach (var item in quantities)
                stock[item.Key] += item.Value;

            return GetMenuLocked();
        }
    }

    public string GetLowStockAlert()
    {
        lock (stockLock)
        {
            var lowProducts = stock
                .Where(item => item.Value < 5)
                .Select(item => $"{item.Key}={item.Value}")
                .ToArray();

            return lowProducts.Length == 0
                ? ""
                : "ALERT " + string.Join(" ", lowProducts);
        }
    }

    public static long GetPreparationSeconds(Dictionary<string, int> quantities)
    {
        long seconds = 0;
        foreach (var item in quantities)
        {
            seconds += item.Key switch
            {
                "coffee" => (long)item.Value * 4,
                "tea" => (long)item.Value * 3,
                "croissant" => (long)item.Value * 2,
                _ => 0
            };
        }

        return seconds;
    }

    private string GetMenuLocked()
    {
        return $"MENU coffee={stock["coffee"]} tea={stock["tea"]} croissant={stock["croissant"]}";
    }
}

internal sealed class CoffeeShopServer
{
    private readonly int port;
    private readonly ShopState shop = new();
    private readonly Queue<Order> waitingOrders = new();
    private readonly object queueLock = new();
    private readonly object logLock = new();
    private readonly object providerLock = new();
    private Socket? providerSocket;
    private object? providerSendLock;
    private string pendingProviderAlert = "";
    private int nextOrderNumber = 1;

    public CoffeeShopServer(int port)
    {
        this.port = port;
    }

    public void Run()
    {
        for (int i = 0; i < Environment.ProcessorCount; i++)
        {
            var worker = new Thread(WorkerLoop) { IsBackground = true, Name = $"Worker-{i + 1}" };
            worker.Start();
        }

        var listeningSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        listeningSocket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
        listeningSocket.Bind(new IPEndPoint(IPAddress.Any, port));
        listeningSocket.Listen(16);

        Log($"server listening on 0.0.0.0:{port}");

        while (true)
        {
            try
            {
                Socket client = listeningSocket.Accept();
                var endpoint = client.RemoteEndPoint?.ToString() ?? "unknown";
                try
                {
                    client.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
                    client.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveTime, 10);
                    client.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveInterval, 2);
                    client.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveRetryCount, 3);
                }
                catch (SocketException exception)
                {
                    Log($"warning: TCP keepalive unavailable ({exception.SocketErrorCode}): endpoint={endpoint}");
                }

                Log($"connected: {endpoint}");

                var handler = new Thread(() => HandleClient(client, endpoint))
                {
                    IsBackground = true,
                    Name = $"Client-{endpoint}"
                };
                handler.Start();
            }
            catch (SocketException exception)
            {
                Log($"error: {exception.SocketErrorCode}");
            }
        }
    }

    private void HandleClient(Socket client, string endpoint)
    {
        var receiver = new SocketMessageReader(client);
        var sendLock = new object();
        var session = new ClientSession(shop);
        bool isProvider = false;

        try
        {
            while (receiver.TryRead(out string? message))
            {
                if (message is null)
                    break;

                string[] words = message.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                if (words.Length == 0)
                {
                    SendError(client, sendLock, endpoint, "missing command");
                    continue;
                }

                if (words[0].Equals("MENU", StringComparison.OrdinalIgnoreCase))
                {
                    if (words.Length != 1)
                    {
                        SendError(client, sendLock, endpoint, "MENU takes no parameters");
                        continue;
                    }

                    Send(client, sendLock, shop.GetMenu());
                }
                else if (words[0].Equals("PROVIDER", StringComparison.OrdinalIgnoreCase))
                {
                    if (words.Length != 1)
                    {
                        SendError(client, sendLock, endpoint, "PROVIDER takes no parameters");
                        continue;
                    }

                    if (!RegisterProvider(client, sendLock, endpoint))
                    {
                        SendError(client, sendLock, endpoint, "provider already connected");
                        continue;
                    }

                    isProvider = true;
                    Send(client, sendLock, "PROVIDER registered");
                }
                else if (words[0].Equals("DELIVER", StringComparison.OrdinalIgnoreCase))
                {
                    if (!isProvider)
                    {
                        SendError(client, sendLock, endpoint, "only the provider can deliver");
                        continue;
                    }

                    if (words.Length != 2)
                    {
                        SendError(client, sendLock, endpoint, "wrong DELIVER parameters");
                        continue;
                    }

                    if (!TryParseOrder(words[1], out Dictionary<string, int>? quantities, out string? parseError))
                    {
                        SendError(client, sendLock, endpoint, parseError ?? "invalid delivery");
                        continue;
                    }

                    if (quantities is null)
                    {
                        SendError(client, sendLock, endpoint, "missing or wrong parameter");
                        continue;
                    }

                    string stockStatus = shop.AddProducts(quantities);
                    Log($"delivery: {words[1]}, endpoint={endpoint}");
                    Send(client, sendLock, $"DELIVERED {stockStatus}");
                    NotifyStockChanged();
                }
                else if (words[0].Equals("ORDER", StringComparison.OrdinalIgnoreCase))
                {
                    if (words.Length != 2)
                    {
                        SendError(client, sendLock, endpoint, "wrong ORDER parameters");
                        continue;
                    }

                    if (!TryParseOrder(words[1], out Dictionary<string, int>? quantities, out string? parseError))
                    {
                        SendError(client, sendLock, endpoint, parseError ?? "invalid order");
                        continue;
                    }

                    if (quantities is null)
                    {
                        SendError(client, sendLock, endpoint, "missing or wrong parameter");
                        continue;
                    }

                    if (!shop.TryTakeProducts(quantities, out string stockStatus))
                    {
                        Log($"order refused: requested={words[1]}, {stockStatus}, endpoint={endpoint}");
                        Send(client, sendLock, $"REFUSED {stockStatus}");
                        continue;
                    }

                    NotifyStockChanged();

                    long preparation = ShopState.GetPreparationSeconds(quantities);
                    int orderNumber = Interlocked.Increment(ref nextOrderNumber) - 1;
                    var order = new Order(orderNumber, endpoint, client, sendLock, quantities, preparation, shop, session);
                    session.RegisterOrder(order);

                    lock (queueLock)
                    {
                        waitingOrders.Enqueue(order);
                        Monitor.PulseAll(queueLock);
                    }

                    Send(client, sendLock, $"ACCEPTED order={order.Number} preparation={preparation}");
                    Log($"order accepted: order={order.Number}, endpoint={endpoint}");
                }
                else
                {
                    SendError(client, sendLock, endpoint, "unknown command");
                }
            }

            Log($"connection closed: {endpoint}");
        }
        catch (SocketException exception)
        {
            Log($"error {exception.SocketErrorCode}: endpoint={endpoint}");
        }
        catch (InvalidDataException)
        {
            SendError(client, sendLock, endpoint, "message too long");
        }
        catch (DecoderFallbackException)
        {
            SendError(client, sendLock, endpoint, "invalid UTF-8 message");
        }
        catch (Exception exception)
        {
            Log($"error {exception.GetType().Name}: endpoint={endpoint}");
            Send(client, sendLock, "ERROR server error");
        }
        finally
        {
            lock (providerLock)
            {
                if (ReferenceEquals(providerSocket, client))
                {
                    providerSocket = null;
                    providerSendLock = null;
                    Log($"provider disconnected: {endpoint}");
                }
            }

            if (session.CancelOutstanding())
                NotifyStockChanged();

            try
            {
                client.Shutdown(SocketShutdown.Both);
            }
            catch (SocketException)
            {
            }
            catch (ObjectDisposedException)
            {
            }
            client.Close();
        }
    }

    private void SendError(Socket client, object sendLock, string endpoint, string error)
    {
        Log($"error: {error}, endpoint={endpoint}");
        Send(client, sendLock, $"ERROR {error}");
    }

    private bool RegisterProvider(Socket client, object sendLock, string endpoint)
    {
        lock (providerLock)
        {
            if (providerSocket is not null && !ReferenceEquals(providerSocket, client))
            {
                Log($"provider registration rejected: {endpoint}");
                return false;
            }

            providerSocket = client;
            providerSendLock = sendLock;
            if (!string.IsNullOrEmpty(pendingProviderAlert))
                Send(client, sendLock, pendingProviderAlert);
        }

        Log($"provider registered: {endpoint}");
        return true;
    }

    private void NotifyStockChanged()
    {
        string alert = shop.GetLowStockAlert();

        lock (providerLock)
        {
            if (string.IsNullOrEmpty(alert))
            {
                pendingProviderAlert = "";
                return;
            }

            if (pendingProviderAlert == alert)
                return;

            pendingProviderAlert = alert;

            if (providerSocket is not null && providerSendLock is not null)
                Send(providerSocket, providerSendLock, alert);
        }
    }

    private static bool TryParseOrder(
        string text,
        out Dictionary<string, int>? quantities,
        out string? error)
    {
        quantities = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        var parts = text.Split(';');

        if (string.IsNullOrWhiteSpace(text))
        {
            error = "missing or wrong parameter";
            quantities = null;
            return false;
        }

        foreach (string part in parts)
        {
            var assignment = part.Split('=', StringSplitOptions.TrimEntries);
            if (assignment.Length != 2 ||
                !IsKnownProduct(assignment[0]) ||
                !int.TryParse(assignment[1], out int quantity) ||
                quantity <= 0)
            {
                error = "unknown product or quantity that is not positive";
                quantities = null;
                return false;
            }

            string product = assignment[0].ToLowerInvariant();
            if (quantities.TryGetValue(product, out int existing))
            {
                if (quantity > int.MaxValue - existing)
                {
                    error = "quantity is too large";
                    quantities = null;
                    return false;
                }

                quantities[product] = existing + quantity;
            }
            else
            {
                quantities[product] = quantity;
            }
        }

        error = null;
        return true;
    }

    private static bool IsKnownProduct(string product)
    {
        return product.Equals("coffee", StringComparison.OrdinalIgnoreCase) ||
               product.Equals("tea", StringComparison.OrdinalIgnoreCase) ||
               product.Equals("croissant", StringComparison.OrdinalIgnoreCase);
    }

    private void WorkerLoop()
    {
        while (true)
        {
            Order? order = null;
            try
            {
                lock (queueLock)
                {
                    while (!waitingOrders.TryDequeue(out order))
                        Monitor.Wait(queueLock);
                }

                if (order.WaitForPreparationOrCancellation())
                {
                    order.Session.CompleteOrder(order);
                    Log($"order canceled: order={order.Number}, endpoint={order.Endpoint}");
                    continue;
                }

                if (order.TryComplete(() => Send(order.Client, order.SendLock, $"READY order={order.Number}")))
                {
                    order.Session.CompleteOrder(order);
                    Log($"order ready: order={order.Number}, endpoint={order.Endpoint}");
                }
                else
                {
                    order.Session.CompleteOrder(order);
                    if (order.IsCanceled)
                    {
                        NotifyStockChanged();
                        Log($"order canceled: order={order.Number}, endpoint={order.Endpoint}");
                    }
                    else
                    {
                        Log($"error: ready could not be sent, endpoint={order.Endpoint}");
                    }
                }
            }
            catch (Exception exception)
            {
                Log($"worker error {exception.GetType().Name}: {exception.Message}");

                if (order is not null)
                {
                    if (order.Cancel())
                        NotifyStockChanged();

                    order.Session.CompleteOrder(order);
                }
            }
        }
    }

    private static bool Send(Socket socket, object sendLock, string message)
    {
        lock (sendLock)
        {
            try
            {
                byte[] bytes = SocketProtocol.Encode(message);
                int sent = 0;

                while (sent < bytes.Length)
                {
                    int count = socket.Send(bytes, sent, bytes.Length - sent, SocketFlags.None);
                    if (count == 0)
                        return false;
                    sent += count;
                }

                return true;
            }
            catch (SocketException)
            {
                return false;
            }
            catch (ObjectDisposedException)
            {
                return false;
            }
        }
    }

    private void Log(string message)
    {
        lock (logLock)
            Console.WriteLine($"{DateTime.Now:HH:mm:ss} {message}");
    }
}

internal sealed class ClientSession
{
    private readonly object sync = new();
    private readonly List<Order> orders = new();
    private readonly ShopState shop;
    private bool disconnected;

    public ClientSession(ShopState shop)
    {
        this.shop = shop;
    }

    public void RegisterOrder(Order order)
    {
        lock (sync)
        {
            if (disconnected)
                throw new InvalidOperationException("Cannot add an order to a disconnected client.");

            orders.Add(order);
        }
    }

    public bool CancelOutstanding()
    {
        lock (sync)
        {
            disconnected = true;
            bool restoredStock = false;
            foreach (Order order in orders)
                restoredStock |= order.Cancel();

            return restoredStock;
        }
    }

    public void CompleteOrder(Order order)
    {
        lock (sync)
        {
            if (orders.Remove(order))
                order.DisposeCancellation();
        }
    }
}

internal sealed class Order
{
    private readonly object stateLock = new();
    private readonly ShopState shop;
    private bool canceled;
    private bool completed;

    public Order(int number, string endpoint, Socket client, object sendLock,
        Dictionary<string, int> quantities, long preparationSeconds, ShopState shop, ClientSession session)
    {
        Number = number;
        Endpoint = endpoint;
        Client = client;
        SendLock = sendLock;
        Quantities = quantities;
        PreparationSeconds = preparationSeconds;
        this.shop = shop;
        Session = session;
    }

    public int Number { get; }
    public string Endpoint { get; }
    public Socket Client { get; }
    public object SendLock { get; }
    public Dictionary<string, int> Quantities { get; }
    public long PreparationSeconds { get; }
    public ManualResetEvent Cancellation { get; } = new(false);
    public ClientSession Session { get; }
    public bool IsCanceled
    {
        get
        {
            lock (stateLock)
                return canceled;
        }
    }

    public bool Cancel()
    {
        lock (stateLock)
        {
            if (canceled || completed)
                return false;

            canceled = true;
            shop.AddProducts(Quantities);
            Cancellation.Set();
            return true;
        }
    }

    public bool TryComplete(Func<bool> sendReady)
    {
        lock (stateLock)
        {
            if (canceled || completed)
                return false;

            if (!sendReady())
            {
                canceled = true;
                shop.AddProducts(Quantities);
                Cancellation.Set();
                return false;
            }

            completed = true;
            return true;
        }
    }

    public bool WaitForPreparationOrCancellation()
    {
        long remainingMilliseconds = PreparationSeconds * 1000;

        while (remainingMilliseconds > 0)
        {
            int interval = (int)Math.Min(remainingMilliseconds, int.MaxValue);
            if (Cancellation.WaitOne(interval))
                return true;

            remainingMilliseconds -= interval;
        }

        return Cancellation.WaitOne(0);
    }

    public void DisposeCancellation()
    {
        Cancellation.Dispose();
    }
}

internal sealed class CoffeeShopClient
{
    private readonly string address;
    private readonly int port;
    private readonly bool provider;

    public CoffeeShopClient(string address, int port, bool provider)
    {
        this.address = address;
        this.port = port;
        this.provider = provider;
    }

    public void Run()
    {
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        socket.Connect(IPAddress.Parse(address), port);
        Console.WriteLine($"Connected to {address}:{port}");
        Console.WriteLine(provider
            ? "Provider commands: DELIVER coffee=20;tea=10"
            : "Client commands: MENU | ORDER coffee=2;tea=1");

        if (provider)
        {
            Send(socket, "PROVIDER");
        }

        var disconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var receiver = new Thread(() => ReceiveMessages(socket, disconnected)) { IsBackground = true };
        receiver.Start();

        while (true)
        {
            Task<string?> inputTask = Task.Run(Console.ReadLine);
            Task completed = Task.WhenAny(inputTask, disconnected.Task).GetAwaiter().GetResult();
            if (completed == disconnected.Task)
                break;

            string? input = inputTask.GetAwaiter().GetResult();
            if (input is null)
                break;

            if (input.Equals("QUIT", StringComparison.OrdinalIgnoreCase))
                break;

            try
            {
                Send(socket, input);
            }
            catch (SocketException)
            {
                Console.WriteLine("ERROR: server disappeared");
                break;
            }
        }

        try
        {
            socket.Shutdown(SocketShutdown.Both);
        }
        catch (SocketException)
        {
        }
        socket.Close();
    }

    private static void ReceiveMessages(Socket socket, TaskCompletionSource disconnected)
    {
        var reader = new SocketMessageReader(socket);

        try
        {
            while (reader.TryRead(out string? message))
            {
                if (message is null)
                    break;
                Console.WriteLine($"SERVER: {message}");
            }

            Console.WriteLine("SERVER: disconnected");
        }
        catch (SocketException exception)
        {
            Console.WriteLine($"SERVER: disconnected ({exception.SocketErrorCode})");
        }
        catch (InvalidDataException)
        {
            Console.WriteLine("SERVER ERROR: message too long");
        }
        catch (DecoderFallbackException)
        {
            Console.WriteLine("SERVER ERROR: invalid UTF-8 message");
        }
        finally
        {
            disconnected.TrySetResult();
        }
    }

    private static void Send(Socket socket, string message)
    {
        byte[] bytes = SocketProtocol.Encode(message);
        int sent = 0;

        while (sent < bytes.Length)
        {
            int count = socket.Send(bytes, sent, bytes.Length - sent, SocketFlags.None);
            if (count == 0)
                throw new SocketException((int)SocketError.ConnectionReset);
            sent += count;
        }
    }
}

internal static class SocketProtocol
{
    public static byte[] Encode(string message)
    {
        return Encoding.UTF8.GetBytes(message + "\n");
    }
}

internal sealed class SocketMessageReader
{
    private const int MaximumMessageBytes = 4096;
    private readonly Socket socket;
    private readonly MemoryStream incompleteBytes = new();
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    public SocketMessageReader(Socket socket)
    {
        this.socket = socket;
    }

    public bool TryRead(out string? message)
    {
        while (true)
        {
            int newlineIndex = FindNewline();
            if (newlineIndex >= 0)
            {
                if (newlineIndex > MaximumMessageBytes)
                    throw new InvalidDataException("Message exceeded the maximum length.");

                byte[] bytes = incompleteBytes.ToArray();
                RemoveBytes(newlineIndex + 1);
                message = StrictUtf8.GetString(bytes, 0, newlineIndex).TrimEnd('\r');
                return true;
            }

            if (incompleteBytes.Length > MaximumMessageBytes)
                throw new InvalidDataException("Message exceeded the maximum length.");

            var buffer = new byte[4096];
            int received = socket.Receive(buffer);

            if (received == 0)
            {
                message = null;
                return false;
            }

            incompleteBytes.Write(buffer, 0, received);
        }
    }

    private int FindNewline()
    {
        byte[] bytes = incompleteBytes.ToArray();
        for (int i = 0; i < bytes.Length; i++)
            if (bytes[i] == '\n')
                return i;

        return -1;
    }

    private void RemoveBytes(int count)
    {
        byte[] remaining = new byte[incompleteBytes.Length - count];
        byte[] bytes = incompleteBytes.ToArray();
        Array.Copy(bytes, count, remaining, 0, remaining.Length);

        incompleteBytes.SetLength(0);
        incompleteBytes.Position = 0;
        incompleteBytes.Write(remaining, 0, remaining.Length);
    }
}
