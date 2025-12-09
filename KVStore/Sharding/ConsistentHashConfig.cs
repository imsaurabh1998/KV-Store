namespace KVStore.Sharding;

public record ClusterNode(string Id, string Address);

public static class ConsistentHashConfig
{
    // The number of Virtual Nodes (VNodes) per physical server.
    // Higher numbers lead to better distribution but increase setup time.
    public const int VNodesPerNode = 100;

    // Define the initial two-node cluster for local testing
    public static readonly List<ClusterNode> InitialNodes = new List<ClusterNode>
    {
        new ClusterNode("node-a", "localhost:6379"),
        new ClusterNode("node-b", "localhost:6380")
    };
}