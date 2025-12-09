using KVStore.Sharding;

namespace KVStore.Monitor;

public class ClusterHealthMonitor
{
    private readonly ConsistentHash _router;
    private readonly HttpClient _httpClient;
    private readonly ClusterNode _localNode; // We need to know who WE are
    
    // Track failed attempts to avoid flapping (marking down/up too quickly)
    private readonly Dictionary<string, int> _failureCounts = new();
    private const int FailureThreshold = 3; 

    public ClusterHealthMonitor(ConsistentHash router, ClusterNode localNode)
    {
        _router = router;
        _localNode = localNode;
        _httpClient = new HttpClient { Timeout = TimeSpan.FromSeconds(1) };
    }

    public async Task StartAsync(CancellationToken token)
    {
        Console.WriteLine("[Monitor] Cluster Health Monitor started...");

        // while (!token.IsCancellationRequested)
        // {
        //     foreach (var node in _allNodes)
        //     {
        //         // Don't ping yourself (optional optimization)
        //         // if (node.Address.Contains(Program.Port.ToString())) continue;
        //
        //         bool isAlive = await PingNodeAsync(node);
        //
        //         if (!isAlive)
        //         {
        //             if (!_failureCounts.ContainsKey(node.Id)) _failureCounts[node.Id] = 0;
        //             _failureCounts[node.Id]++;
        //
        //             if (_failureCounts[node.Id] >= FailureThreshold)
        //             {
        //                 // MARK DOWN: Remove from ring implies "Failover to Replica"
        //                 _router.RemoveNode(node.Id);
        //             }
        //         }
        //         else
        //         {
        //             // Node is healthy
        //             _failureCounts[node.Id] = 0;
        //             
        //             // MARK UP: Ensure it's back in the ring (Auto-Recovery)
        //             _router.AddNode(node); 
        //         }
        //     }
        //
        //     // Wait 2 seconds before next heartbeat cycle
        //     await Task.Delay(2000, token);
        // }
        
        while (!token.IsCancellationRequested)
        {
            // 1. Optimization: Find ONLY my immediate neighbor (Successor)
            ClusterNode neighbor = GetSuccessorNode();

            if (neighbor.Id != _localNode.Id)
            {
                // 2. Check only this specific node
                bool isAlive = await PingNodeAsync(neighbor);

                if (!isAlive)
                {
                    HandleFailure(neighbor);
                }
            }

            await Task.Delay(2000, token);
        }
    }

    private async Task<bool> PingNodeAsync(ClusterNode node)
    {
        try
        {
            // Simple GET /health check
            // Note: We need to implement this command in HandleClientAsync next
            var url = $"http://{node.Address.Replace(":", ":")}/command?health_check=true";
            var response = await _httpClient.GetAsync(url);
            return response.IsSuccessStatusCode;
        }
        catch
        {
            return false;
        }
    }
    

    private ClusterNode GetSuccessorNode()
    {
        // In a real Consistent Hash implementation with VNodes, getting the distinct 
        // physical neighbor requires sorting unique nodes by their hash position.
        
        // Simplified Logic: 
        // 1. Get all unique physical nodes currently in the ring
        var allNodes = _router.GetAllUniqueNodes(); // You'd need to add this helper to ConsistentHash
        
        // 2. Sort them to form the physical circle
        allNodes.Sort((a, b) => string.Compare(a.Id, b.Id)); 

        // 3. Find my index
        int myIndex = allNodes.FindIndex(n => n.Id == _localNode.Id);
        
        // 4. Return the next node (wrapping around)
        int nextIndex = (myIndex + 1) % allNodes.Count;
        return allNodes[nextIndex];
    }
    
    private void HandleFailure(ClusterNode node)
    {
        // Logic to remove node and alert others (Gossip) would go here
        Console.WriteLine($"[Alert] Neighbor {node.Id} is DOWN!");
        _router.RemoveNode(node.Id);
    }
}