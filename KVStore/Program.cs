using System.Net;
using System.Net.Sockets;
using System.Text;
using KVStore.Model;
using KVStore.Monitor;
using KVStore.Parser;
using KVStore.Sharding;
using KVStore.Store;

namespace KVStore;

public static class Program
{
    private const int Port = 6379; // Standard Redis port

    // 1. Identify the local node instance and initialize the Router
    private static readonly ClusterNode LocalNode = ConsistentHashConfig.InitialNodes
        .First(n => n.Address.EndsWith(Port.ToString())); // Assumes this server runs on the port specified

    private static readonly ConsistentHash Router =
        new ConsistentHash(ConsistentHashConfig.InitialNodes);

    // Helper client for forwarding requests to other nodes
    private static readonly HttpClient HttpClient = new HttpClient();

    // Instantiate the data store globally so all client Tasks share the same instance.
    private static readonly DataStore Store = new DataStore();

    public static async Task Main(string[] args)
    {
        // Initialize persistence and load data before starting the network listener
        using (Store)
        {
            Store.InitializePersistence();

            // Start the Health Monitor in a background task
            var monitor = new ClusterHealthMonitor(Router, LocalNode);
            CancellationTokenSource cts = new CancellationTokenSource();
            _ = Task.Run(() => monitor.StartAsync(cts.Token));
            
            
            // 1. Setup the Listener
            // IPAddress.Any means "listen on all network interfaces" (Wifi, Ethernet, Localhost)
            TcpListener server = new TcpListener(IPAddress.Any, Port);
            server.Start();

            Console.WriteLine($"[*] Server started on port {Port}");

            while (true)
            {
                // 2. The Accept Loop
                // This line "pauses" effectively without blocking the CPU until a client connects.
                TcpClient client = await server.AcceptTcpClientAsync();

                string clientUniqueId = client.Client.RemoteEndPoint.ToString();
                Console.WriteLine($"[+] Client connected! Client unique id: {clientUniqueId}");

                // 3. Handle Client in a separate Task
                // We do NOT await here. We want the loop to continue immediately 
                // to accept the NEXT client while this one is being processed.
                _ = HandleClientAsync(client, clientUniqueId);
            }
        }
    }

    private static async Task HandleClientAsync(TcpClient client, string clientUniqueId)
    {
        using (client)
        using (NetworkStream stream = client.GetStream())
        {
            byte[] buffer = new byte[1024];

            while (true)
            {
                try
                {
                    int bytesRead = await stream.ReadAsync(buffer, 0, buffer.Length);
                    if (bytesRead == 0) break;

                    string request = Encoding.UTF8.GetString(buffer, 0, bytesRead);

                    // 0. INTERCEPT HEALTH CHECKS (Before command parsing)
                    // The HTTP client sends GET requests which look different from raw RESP, 
                    // but for our simple prototype, we can check the HTTP header or query string.
                    if (request.Contains("health_check=true"))
                    {
                        string httpResponse = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK";
                        byte[] healthBytes = Encoding.UTF8.GetBytes(httpResponse);
                        await stream.WriteAsync(healthBytes, 0, healthBytes.Length);
                        return; // Exit immediately
                    }
                    
                    List<string>? parsedCommand = RespParser.ParseCommand(request);
                    string response = string.Empty;

                    if (parsedCommand == null || parsedCommand.Count == 0)
                    {
                        response = RespFormatter.Error("Malformed command");
                    }
                    else
                    {
                        // 1. Extract command and arguments
                        string commandName = parsedCommand[0].ToUpperInvariant();
                        List<string> args = parsedCommand.Skip(1).ToList();

                        Console.WriteLine($"Command: {commandName}, Args: {string.Join(", ", args)}");

                        // Check for the replication flag (simplistic check for prototype)
                        bool isReplicationWrite = request.Contains("replication=True");
                        
                        // 2. Command Routing (The core logic switch)
                        switch (commandName)
                        {
                            case "SET":
                            case "DEL":
                                // 1. If this is a replication write, execute locally and stop the routing/replication process.
                                if (isReplicationWrite)
                                {
                                    // Execute the command directly without re-routing or re-replicating
                                    // Note: DataStore methods should be called here (simplified logic):
                                    if (commandName == "SET") Store.Set(args[0], args[1], request);
                                    else if (commandName == "DEL") Store.Delete(args[0], request);

                                    response = RespFormatter
                                        .SimpleString("OK_REPLICA"); // Custom success for internal tracking
                                    break;
                                }

                                // 2. Client Request (Requires Routing and Replication)
                                if (args.Count < 1)
                                {
                                    /* error handling */
                                    break;
                                }

                                string key = args[0];
                                List<ClusterNode> responsibleNodes = Router.GetResponsibleNodes(key);
                                ClusterNode masterNode = responsibleNodes.First();

                                if (masterNode.Id != LocalNode.Id)
                                {
                                    // --- Delegation (Not the Master) ---
                                    Console.WriteLine($"[Forwarding Client] Key '{key}' belongs to {masterNode.Id}");
                                    response = await ForwardCommandAsync(masterNode, request);
                                    break;
                                }

                                // 3. Execution (We ARE the Master) - Perform Local Write and Replication
                                Console.WriteLine(
                                    $"[Master Write] Key '{key}' handled by {LocalNode.Id}. Replicating...");

                                // Perform local write first (Master)
                                if (commandName == "SET") Store.Set(args[0], args[1], request);
                                else if (commandName == "DEL") Store.Delete(args[0], request);

                                // Identify Replicas
                                var replicaNodes = responsibleNodes.Skip(1).ToList();

                                // Forward write command to all Replicas
                                var replicationTasks = replicaNodes
                                    .Select(node => ForwardCommandAsync(node, request, isReplicationWrite: true))
                                    .ToList();

                                // 4. Quorum Wait (W=2: Master + 1 Replica)
                                // Wait for all replica tasks to complete, then check the required quorum (1 success in replicas).
                                await Task.WhenAll(replicationTasks);

                                int successfulReplicas = replicationTasks.Count(t =>
                                    t.IsCompletedSuccessfully && t.Result.Contains("OK_REPLICA"));

                                if (successfulReplicas >= 1) // Quorum of 2 total nodes (Master + 1 Replica)
                                {
                                    response = RespFormatter.SimpleString("OK");
                                }
                                else
                                {
                                    // Fail the write if quorum is not met (system is partition tolerant)
                                    response = RespFormatter.Error("QUORUM_FAILURE: Only master wrote successfully.");
                                }

                                break;
                            case "GET":
                                if (args.Count < 1)
                                {
                                    response = RespFormatter.Error($"Missing key for {commandName}");
                                    break;
                                }

                                // The key is always the first argument
                                string getKey = args[0];

                                // 1. Find the Master Node for the key
                                ClusterNode targetNode = Router.GetNodeForKey(getKey);

                                if (targetNode.Id == LocalNode.Id)
                                {
                                    // --- Execute Locally (We are the Master) ---
                                    Console.WriteLine($"[Local Execution] Key '{getKey}' handled by {LocalNode.Id}");

                                    // Execute the original logic (assuming you updated DataStore to accept rawRespCommand)
                                    if (commandName == "SET")
                                    {
                                        Store.Set(args[0], args[1], request);
                                        response = RespFormatter.SimpleString("OK");
                                    }
                                    else if (commandName == "GET")
                                    {
                                        string? value = Store.Get(getKey);
                                        response = value != null
                                            ? RespFormatter.BulkString(value)
                                            : RespFormatter.NullString();
                                    }
                                    else // DEL
                                    {
                                        int count = Store.Delete(getKey, request);
                                        response = RespFormatter.Integer(count);
                                    }
                                }
                                else
                                {
                                    // --- Delegate/Forward ---
                                    Console.WriteLine($"[Forwarding] Key '{getKey}' belongs to {targetNode.Id}");
                                    response = await ForwardCommandAsync(targetNode, request, isReplicationWrite);
                                }

                                break;
                            case "CONFIG": // Local commands (no routing needed)
                                // ... (existing CONFIG logic remains here) ...
                                response = RespFormatter.SimpleString("OK");
                                break;

                            default:
                                response = RespFormatter.Error($"Unknown command '{commandName}'");
                                break;
                        }
                    }

                    // 3. Send the Response
                    byte[] responseBytes = Encoding.UTF8.GetBytes(response);
                    await stream.WriteAsync(responseBytes, 0, responseBytes.Length);
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Error: {ex.Message}");
                    break;
                }
            }
        }

        Console.WriteLine($"[-] Client disconnected. Client Id : {clientUniqueId}");
    }

    private static async Task<string> ForwardCommandAsync(ClusterNode targetNode, string rawRespCommand,
        bool isReplicationWrite = false)
    {
        try
        {
            // Note: For a true KV store, you would use raw TCP sockets for efficiency.
            // We use HTTP here to simplify client connections and reduce code complexity.

            // Example: POST the raw RESP command to the target node's REST endpoint
            // Add a query parameter to indicate this is an internal replication write
            var url = $"http://{targetNode.Address.Replace(":", ":")}/command?replication={isReplicationWrite}";
            var content = new StringContent(rawRespCommand, Encoding.UTF8, "text/plain");

            var response = await HttpClient.PostAsync(url, content);
            return await response.Content.ReadAsStringAsync(); // Assume response is raw RESP
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[ERROR] Failed to forward to {targetNode.Id}: {ex.Message}");
            return RespFormatter.Error("FORWARD_FAILURE");
        }
    }
}

//Open Question
//1. How Compaction works in case of the long log files.
//2. How we implement the background job/service which run compaction for logging
//3. In real world, we did auto scaling when load increases how we gonna implement that
//4. On Scaling part, how new containers spawn and assign the port and register into the consistent hashing ring.
//5. Implement Hearbeat for the nodes.
//6. Added SET, DEL command run for the master and GET command query hit on the replica sets.
//7. If any of the node down?
//8. 