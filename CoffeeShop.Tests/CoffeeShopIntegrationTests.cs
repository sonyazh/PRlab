using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;

namespace CoffeeShop.Tests;

public sealed class CoffeeShopIntegrationTests
{
    [Fact]
    public async Task DisconnectingClientRestoresPreparingAndQueuedOrders()
    {
        await using var server = await ShopServer.StartAsync();
        await using var client = await TestConnection.ConnectAsync(server.Port);

        await client.SendAsync("MENU");
        string originalMenu = await client.ReceiveLineAsync();

        await client.SendAsync("ORDER coffee=10");
        Assert.StartsWith("ACCEPTED ", await client.ReceiveLineAsync());

        await Task.Delay(150);
        await client.SendAsync("ORDER croissant=1");
        Assert.StartsWith("ACCEPTED ", await client.ReceiveLineAsync());
        client.Dispose();

        string recoveredMenu = await WaitForMenuAsync(server.Port, originalMenu);
        Assert.Equal(originalMenu, recoveredMenu);
    }

    [Fact]
    public async Task OversizedUnterminatedMessageGetsErrorAndOtherClientsStillWork()
    {
        await using var server = await ShopServer.StartAsync();
        await using var malformedClient = await TestConnection.ConnectAsync(server.Port);

        await malformedClient.SendBytesAsync(Encoding.UTF8.GetBytes(new string('x', 4097)));
        Assert.Equal("ERROR message too long", await malformedClient.ReceiveLineAsync());

        await using var validClient = await TestConnection.ConnectAsync(server.Port);
        await validClient.SendAsync("MENU");
        Assert.StartsWith("MENU coffee=", await validClient.ReceiveLineAsync());
    }

    [Fact]
    public async Task LargeBatchOfShortMessagesIsNotTreatedAsOneOversizedMessage()
    {
        await using var server = await ShopServer.StartAsync();
        await using var client = await TestConnection.ConnectAsync(server.Port);

        await client.SendBytesAsync(Encoding.UTF8.GetBytes(new string('x', 4096)));
        await Task.Delay(100);
        byte[] followingMessages = Encoding.UTF8.GetBytes("\n" + string.Concat(Enumerable.Repeat("MENU\n", 3)));
        await client.SendBytesAsync(followingMessages);

        Assert.Equal("ERROR unknown command", await client.ReceiveLineAsync());
        for (int i = 0; i < 3; i++)
            Assert.StartsWith("MENU coffee=", await client.ReceiveLineAsync());
    }

    [Fact]
    public async Task InvalidUtf8GetsErrorAndOtherClientsStillWork()
    {
        await using var server = await ShopServer.StartAsync();
        await using var malformedClient = await TestConnection.ConnectAsync(server.Port);

        await malformedClient.SendBytesAsync(new byte[] { 0xff, (byte)'\n' });
        Assert.Equal("ERROR invalid UTF-8 message", await malformedClient.ReceiveLineAsync());

        await using var validClient = await TestConnection.ConnectAsync(server.Port);
        await validClient.SendAsync("MENU");
        Assert.StartsWith("MENU coffee=", await validClient.ReceiveLineAsync());
    }

    [Theory]
    [InlineData("", "ERROR missing command")]
    [InlineData("UNKNOWN", "ERROR unknown command")]
    [InlineData("ORDER", "ERROR wrong ORDER parameters")]
    [InlineData("ORDER coffee=0", "ERROR unknown product or quantity that is not positive")]
    [InlineData("ORDER unknown=1", "ERROR unknown product or quantity that is not positive")]
    [InlineData("ORDER coffee=1;", "ERROR unknown product or quantity that is not positive")]
    [InlineData("ORDER coffee=2147483647;coffee=1", "ERROR quantity is too large")]
    public async Task InvalidCommandsReceiveErrorsAndConnectionRemainsUsable(string command, string expected)
    {
        await using var server = await ShopServer.StartAsync();
        await using var client = await TestConnection.ConnectAsync(server.Port);

        await client.SendAsync(command);
        Assert.Equal(expected, await client.ReceiveLineAsync());
        await client.SendAsync("MENU");
        Assert.StartsWith("MENU coffee=", await client.ReceiveLineAsync());
    }

    [Fact]
    public async Task ShopContinuesAfterProviderDisconnects()
    {
        await using var server = await ShopServer.StartAsync();
        await using (var provider = await TestConnection.ConnectAsync(server.Port))
        {
            await provider.SendAsync("PROVIDER");
            Assert.Equal("PROVIDER registered", await provider.ReceiveLineAsync());
        }

        await using var client = await TestConnection.ConnectAsync(server.Port);
        await client.SendAsync("MENU");
        Assert.StartsWith("MENU coffee=", await client.ReceiveLineAsync());
    }

    [Fact]
    public async Task SecondProviderIsRejectedWithoutReplacingTheFirst()
    {
        await using var server = await ShopServer.StartAsync();
        await using var firstProvider = await TestConnection.ConnectAsync(server.Port);
        await using var secondProvider = await TestConnection.ConnectAsync(server.Port);

        await firstProvider.SendAsync("PROVIDER");
        Assert.Equal("PROVIDER registered", await firstProvider.ReceiveLineAsync());

        await secondProvider.SendAsync("PROVIDER");
        Assert.Equal("ERROR provider already connected", await secondProvider.ReceiveLineAsync());
        await secondProvider.SendAsync("DELIVER coffee=1");
        Assert.Equal("ERROR only the provider can deliver", await secondProvider.ReceiveLineAsync());

        await firstProvider.SendAsync("DELIVER coffee=1");
        Assert.StartsWith("DELIVERED MENU coffee=", await firstProvider.ReceiveLineAsync());
    }

    [Fact]
    public async Task InteractiveClientExitsWhenServerDisappears()
    {
        await using var server = await ShopServer.StartAsync();
        await using var client = await InteractiveClientProcess.StartAsync(server.ProjectPath, server.Port, provider: false);

        await server.StopAsync();
        await client.WaitForOutputAsync("SERVER: disconnected", TimeSpan.FromSeconds(10));
        await client.WaitForExitAsync();
    }

    [Fact]
    public async Task ProviderClientDisplaysAlertWhileWaitingForInput()
    {
        await using var server = await ShopServer.StartAsync();
        await using var provider = await InteractiveClientProcess.StartAsync(server.ProjectPath, server.Port, provider: true);
        await provider.WaitForOutputAsync("SERVER: PROVIDER registered", TimeSpan.FromSeconds(5));

        await using var client = await TestConnection.ConnectAsync(server.Port);
        await client.SendAsync("MENU");
        string menu = await client.ReceiveLineAsync();
        int coffeeStock = int.Parse(menu.Split("coffee=")[1].Split(' ')[0]);

        await client.SendAsync($"ORDER coffee={coffeeStock - 4}");
        Assert.StartsWith("ACCEPTED ", await client.ReceiveLineAsync());

        await provider.WaitForOutputAsync("SERVER: ALERT coffee=4", TimeSpan.FromSeconds(5));
    }

    private static async Task<string> WaitForMenuAsync(int port, string expectedMenu)
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(3);

        while (DateTime.UtcNow < deadline)
        {
            await using var client = await TestConnection.ConnectAsync(port);
            await client.SendAsync("MENU");
            string menu = await client.ReceiveLineAsync();
            if (menu == expectedMenu)
                return menu;

            await Task.Delay(50);
        }

        return "Stock was not restored before timeout.";
    }

    private sealed class ShopServer : IAsyncDisposable
    {
        private readonly Process process;

        private ShopServer(Process process, int port)
        {
            this.process = process;
            Port = port;
        }

        public int Port { get; }
        public string ProjectPath { get; private set; } = "";

        public static async Task<ShopServer> StartAsync()
        {
            int port = GetFreePort();
            string projectPath = Path.GetFullPath(Path.Combine(
                AppContext.BaseDirectory, "..", "..", "..", "..", "CoffeeShop", "CoffeeShop.csproj"));

            var startInfo = new ProcessStartInfo("dotnet")
            {
                WorkingDirectory = Path.GetDirectoryName(projectPath)!,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true
            };
            startInfo.ArgumentList.Add("run");
            startInfo.ArgumentList.Add("--project");
            startInfo.ArgumentList.Add(projectPath);
            startInfo.ArgumentList.Add("--");
            startInfo.ArgumentList.Add("server");
            startInfo.ArgumentList.Add("--port");
            startInfo.ArgumentList.Add(port.ToString());
            startInfo.Environment["DOTNET_PROCESSOR_COUNT"] = "1";

            var process = Process.Start(startInfo)
                ?? throw new InvalidOperationException("Could not start the CoffeeShop server.");
            process.BeginOutputReadLine();
            process.BeginErrorReadLine();

            var server = new ShopServer(process, port);
            server.ProjectPath = projectPath;
            try
            {
                await server.WaitUntilReadyAsync();
                return server;
            }
            catch
            {
                await server.DisposeAsync();
                throw;
            }
        }

        public async ValueTask DisposeAsync()
        {
            await StopAsync();
            process.Dispose();
        }

        public async Task StopAsync()
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
                await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
            }
        }

        private async Task WaitUntilReadyAsync()
        {
            DateTime deadline = DateTime.UtcNow.AddSeconds(20);

            while (DateTime.UtcNow < deadline)
            {
                if (process.HasExited)
                    throw new InvalidOperationException("CoffeeShop server exited before listening.");

                using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                try
                {
                    await socket.ConnectAsync(IPAddress.Loopback, Port)
                        .WaitAsync(TimeSpan.FromMilliseconds(250));
                    return;
                }
                catch (Exception exception) when (
                    exception is SocketException or TimeoutException)
                {
                    await Task.Delay(50);
                }
            }

            throw new TimeoutException("CoffeeShop server did not start listening in time.");
        }

        private static int GetFreePort()
        {
            using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            return ((IPEndPoint)socket.LocalEndPoint!).Port;
        }
    }

    private sealed class InteractiveClientProcess : IAsyncDisposable
    {
        private readonly Process process;
        private readonly object outputLock = new();
        private readonly StringBuilder output = new();

        private InteractiveClientProcess(Process process)
        {
            this.process = process;
        }

        public static async Task<InteractiveClientProcess> StartAsync(string projectPath, int port, bool provider)
        {
            var startInfo = new ProcessStartInfo("dotnet")
            {
                WorkingDirectory = Path.GetDirectoryName(projectPath)!,
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true
            };
            startInfo.ArgumentList.Add("run");
            startInfo.ArgumentList.Add("--project");
            startInfo.ArgumentList.Add(projectPath);
            startInfo.ArgumentList.Add("--");
            startInfo.ArgumentList.Add("client");
            startInfo.ArgumentList.Add("--address");
            startInfo.ArgumentList.Add("127.0.0.1");
            startInfo.ArgumentList.Add("--port");
            startInfo.ArgumentList.Add(port.ToString());
            if (provider)
                startInfo.ArgumentList.Add("--provider");

            var process = Process.Start(startInfo)
                ?? throw new InvalidOperationException("Could not start the CoffeeShop client.");
            var client = new InteractiveClientProcess(process);
            process.OutputDataReceived += (_, eventArgs) =>
            {
                if (eventArgs.Data is not null)
                {
                    lock (client.outputLock)
                        client.output.AppendLine(eventArgs.Data);
                }
            };
            process.ErrorDataReceived += (_, _) => { };
            process.BeginOutputReadLine();
            process.BeginErrorReadLine();

            try
            {
                await client.WaitForOutputAsync("Connected to ", TimeSpan.FromSeconds(20));
                return client;
            }
            catch
            {
                await client.DisposeAsync();
                throw;
            }
        }

        public async Task WaitForOutputAsync(string expected, TimeSpan timeout)
        {
            DateTime deadline = DateTime.UtcNow + timeout;
            while (DateTime.UtcNow < deadline)
            {
                lock (outputLock)
                    if (output.ToString().Contains(expected, StringComparison.Ordinal))
                        return;

                if (process.HasExited)
                    throw new InvalidOperationException($"CoffeeShop client exited with code {process.ExitCode}.");

                await Task.Delay(25);
            }

            lock (outputLock)
                throw new TimeoutException($"Client did not print '{expected}'. Output: {output}");
        }

        public async Task WaitForExitAsync()
        {
            await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
            process.WaitForExit();
            Assert.Equal(0, process.ExitCode);
        }

        public async ValueTask DisposeAsync()
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
                await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
            }

            process.Dispose();
        }
    }

    private sealed class TestConnection : IAsyncDisposable
    {
        private readonly Socket socket;
        private readonly List<byte> bufferedBytes = new();

        private TestConnection(Socket socket)
        {
            this.socket = socket;
        }

        public static async Task<TestConnection> ConnectAsync(int port)
        {
            var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await socket.ConnectAsync(IPAddress.Loopback, port)
                .WaitAsync(TimeSpan.FromSeconds(5));
            return new TestConnection(socket);
        }

        public async Task SendAsync(string message)
        {
            await SendBytesAsync(Encoding.UTF8.GetBytes(message + "\n"));
        }

        public async Task SendBytesAsync(byte[] bytes)
        {
            int sent = 0;
            while (sent < bytes.Length)
            {
                int count = await socket.SendAsync(bytes.AsMemory(sent), SocketFlags.None)
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(5));
                if (count == 0)
                    throw new IOException("Server closed the connection while sending.");
                sent += count;
            }
        }

        public async Task<string> ReceiveLineAsync()
        {
            while (true)
            {
                int newlineIndex = bufferedBytes.IndexOf((byte)'\n');
                if (newlineIndex >= 0)
                {
                    string line = Encoding.UTF8.GetString(bufferedBytes.Take(newlineIndex).ToArray()).TrimEnd('\r');
                    bufferedBytes.RemoveRange(0, newlineIndex + 1);
                    return line;
                }

                byte[] buffer = new byte[1024];
                int received = await socket.ReceiveAsync(buffer, SocketFlags.None)
                    .WaitAsync(TimeSpan.FromSeconds(5));
                if (received == 0)
                    throw new IOException("Server closed the connection before sending a complete message.");

                bufferedBytes.AddRange(buffer.AsSpan(0, received).ToArray());
            }
        }

        public ValueTask DisposeAsync()
        {
            socket.Dispose();
            return ValueTask.CompletedTask;
        }

        public void Dispose()
        {
            socket.Dispose();
        }
    }
}
