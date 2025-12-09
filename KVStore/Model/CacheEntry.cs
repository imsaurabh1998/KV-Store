namespace KVStore.Model;

public class CacheEntry(string value)
{
    public string Value { get; set; } = value;

    // --- LRU Policy Metadata ---
    // The timestamp when this key was last accessed (read or written).
    public DateTime LastAccessed { get; set; } = DateTime.UtcNow;

    // --- LFU Policy Metadata ---
    // The number of times this key has been accessed.
    public int Frequency { get; set; } = 1; // It was just set/created
}