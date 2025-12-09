using System.Security.Cryptography;
using System.Text;

namespace KVStore.Sharding;

public class ConsistentHash
{
    // The Hash Ring: Maps hash position (int) to the ClusterNode responsible for that range.
    private readonly SortedDictionary<int, ClusterNode> _ring = new SortedDictionary<int, ClusterNode>();
    private readonly Dictionary<string, ClusterNode> _nodeIdVsClusterNodes = new Dictionary<string, ClusterNode>();
    public const int ReplicationFactor = 3; // Master + 2 Replicas


    // --- Constructor: Builds the Ring ---
    public ConsistentHash(IEnumerable<ClusterNode> nodes)
    {
        foreach (var node in nodes)
        {
            AddNode(node);
        }
    }

    // Better hashing is crucial for distribution. We'll use a standard, fast non-cryptographic hash (FNV-1a is ideal, but let's simulate with SHA256 mapping for simplicity).
    private int GetHash(string key)
    {
        using var sha = SHA256.Create();
        // Take the first 4 bytes of the hash to create an int, ensuring a wide distribution.
        var hashBytes = sha.ComputeHash(Encoding.UTF8.GetBytes(key));
        return BitConverter.ToInt32(hashBytes, 0);
    }

    /// <summary>
    /// Adds a physical node and its VNodes to the ring.
    /// </summary>
    public void AddNode(ClusterNode node)
    {
        if (_ring.Values.Any(n => n.Id == node.Id)) return; // Already exists
        
        //Add Node 
        _nodeIdVsClusterNodes[node.Id] = node;
        
        // VNodes spread the node's responsibility across the ring for better load balancing.
        for (int i = 0; i < ConsistentHashConfig.VNodesPerNode; i++)
        {
            // Unique identifier for the VNode
            string vnodeId = $"{node.Id}-vnode-{i}";
            int hash = GetHash(vnodeId);

            _ring[hash] = node;
        }

        Console.WriteLine($"[Hash Ring] Added Node {node.Id} with {ConsistentHashConfig.VNodesPerNode} VNodes.");
    }

    // ... (RemoveNode method would handle removing VNodes here) ...

    /// <summary>
    /// Finds the node responsible for storing a given key.
    /// </summary>
    public ClusterNode GetNodeForKey(string key)
    {
        if (_ring.Count == 0) throw new InvalidOperationException("Hash Ring is empty.");

        int keyHash = GetHash(key);

        // 1. Find the first node on the ring whose position is greater than or equal to the key's hash.
        // This simulates traveling clockwise around the ring.
        foreach (var entry in _ring)
        {
            if (entry.Key >= keyHash)
            {
                // This VNode's physical server is responsible for the key.
                return entry.Value;
            }
        }

        // 2. Wrap Around: If we traversed the entire ring without finding a spot, 
        // the key must map to the first node (the smallest hash).
        return _ring.First().Value;
    }

    public void RemoveNode(string nodeId)
    {
        // 1. Identify all keys (hash positions) associated with this Node ID
        // We use ToList() to materialize the keys so we can modify the dictionary safely
        var nodesToRemove = _ring.Where(pair => pair.Value.Id == nodeId)
            .Select(pair => pair.Key);

        int nodesToRemoveCount = 0;
        // 2. Remove every VNode from the ring
        foreach (var key in nodesToRemove)
        {
            _ring.Remove(key);
            nodesToRemoveCount++;
        }
        
        //3. Remove Physical Node From Dictionary
        if(nodesToRemoveCount > 0) _nodeIdVsClusterNodes.Remove(nodeId);

        Console.WriteLine($"[Cluster] Node {nodeId} detected DOWN. Removed {nodesToRemoveCount} VNodes from ring.");
    }

    /// <summary>
    /// Finds the Master and its (ReplicationFactor - 1) unique Replica Nodes for a key.
    /// </summary>
    public List<ClusterNode> GetResponsibleNodes(string key)
    {
        if (!_ring.Any()) return new List<ClusterNode>();

        int keyHash = GetHash(key);
        var responsibleNodes = new List<ClusterNode>();
        var addedNodes = new HashSet<string>();

        // Get all hash positions from the ring for easier indexing
        var ringPositions = _ring.Keys.ToList();

        // 1. Find the starting index (The Master Node's position)
        int startIndex = 0;

        // Find the first position >= keyHash
        for (int i = 0; i < ringPositions.Count; i++)
        {
            if (ringPositions[i] >= keyHash)
            {
                startIndex = i;
                break;
            }
        }
        // If the loop finishes, startIndex is 0, which correctly handles the wrap-around case 
        // (the key hash is larger than all ring positions, so the Master is the first node).

        // 2. Iterate R times (or until the ring is exhausted), starting at the Master
        for (int i = 0; responsibleNodes.Count < ReplicationFactor; i++)
        {
            // Use modulo to wrap around to the beginning of the list if we reach the end
            int index = (startIndex + i) % ringPositions.Count;
            int currentHash = ringPositions[index];
            ClusterNode node = _ring[currentHash];

            // Ensure we only add unique physical nodes (since there are VNodes)
            if (addedNodes.Add(node.Id))
            {
                responsibleNodes.Add(node);
            }

            // Safety break in case the ring has fewer unique nodes than ReplicationFactor
            if (i >= ringPositions.Count * 2)
            {
                break;
            }
        }

        // This list now correctly contains the Master (at index 0) and its unique Replicas.
        return responsibleNodes;
    }

    public List<ClusterNode> GetAllUniqueNodes() => _nodeIdVsClusterNodes.Values.ToList();
}