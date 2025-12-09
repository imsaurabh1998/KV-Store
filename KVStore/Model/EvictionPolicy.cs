namespace KVStore.Model;

public enum EvictionPolicy
{
    NONE, // No eviction
    LRU,  // Least Recently Used
    LFU   // Least Frequently Used
}