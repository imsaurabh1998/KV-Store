using System.Collections.Concurrent;
using System.Text;
using KVStore.Model;
using KVStore.Parser;

namespace KVStore.Store;
public class DataStore : IDisposable
{
    // The new store holds the CacheEntry object
    private readonly ConcurrentDictionary<string, CacheEntry> _store = 
        new ConcurrentDictionary<string, CacheEntry>();
    
    // New Configuration Properties
    private const int MaxKeys = 1000; // Example capacity
    public EvictionPolicy CurrentPolicy { get; set; } = EvictionPolicy.LRU; // Default
    
    private const string AofFileName = "aof.log";
    private StreamWriter? _aofWriter;

    public void InitializePersistence()
    {
        // 1. Recovery: Rebuild state from log on startup
        LoadAof();

        // 2. Setup Logging: Open the log file for appending new commands
        var aofStream = new FileStream(AofFileName, FileMode.Append, FileAccess.Write, FileShare.Read);
        _aofWriter = new StreamWriter(aofStream, Encoding.UTF8) { AutoFlush = true }; // AutoFlush forces writes to disk immediately
    }

    private void LoadAof()
    {
        if (!File.Exists(AofFileName)) return;

        Console.WriteLine($"[*] Rebuilding state from {AofFileName}...");

        // Note: For simplicity, we assume one command per line in the AOF.
        // In a real implementation, you would need a stream-based RESP parser here.
        foreach (var line in File.ReadLines(AofFileName))
        {
            if (string.IsNullOrWhiteSpace(line)) continue;
            
            // Use the existing parser to turn the RESP line back into arguments
            var commandArgs = RespParser.ParseCommand(line);

            if (commandArgs == null || commandArgs.Count == 0) continue;

            var commandName = commandArgs[0].ToUpperInvariant();
            var args = commandArgs.Skip(1).ToList();

            // Re-execute only write commands
            switch (commandName)
            {
                case "SET":
                    if (args.Count == 2)
                    {
                        _store.AddOrUpdate(
                            args[0],
                            // Factory for new key:
                            (k) => new CacheEntry(args[1]),
                            // Update function for existing key:
                            (existingKey, existingEntry) =>
                            {
                                existingEntry.Value = args[1];
                                existingEntry.LastAccessed = DateTime.UtcNow; // Updated on write
                                existingEntry.Frequency++; // Also count as an access
                                return existingEntry;
                            }
                        );
                    }
                    break;
                
                case "DEL":
                    if (args.Count == 1) _store.TryRemove(args[0], out _);
                    break;
            }
        }
        Console.WriteLine($"[*] State rebuilt successfully. {_store.Count} keys loaded.");
    }
    
    // Helper to log the raw RESP command string before execution
    private void LogCommand(string respCommand)
    {
        if (_aofWriter == null) return;
        // The RESP string already contains the \r\n terminator
        _aofWriter.Write(respCommand); 
        // Note: AutoFlush in the constructor handles the actual disk write (Flush)
    }
    
    // ... IDisposable implementation for cleanup
    public void Dispose()
    {
        _aofWriter?.Dispose();
    }

    public bool Set(string key, string value, string rawRespCommand)
    {
        // 1. Evict any key if necessary to make room for the new one
        EvictIfNeeded(); 

        // 2. LOG COMMAND (Write Ahead)
        LogCommand(rawRespCommand); 

        // 3. EXECUTE COMMAND (In-Memory)
        _store.AddOrUpdate(
            key, 
            // Factory for new key:
            (k) => new CacheEntry(value), 
            // Update function for existing key:
            (existingKey, existingEntry) => 
            {
                existingEntry.Value = value;
                existingEntry.LastAccessed = DateTime.UtcNow; // Updated on write
                existingEntry.Frequency++; // Also count as an access
                return existingEntry;
            }
        );
        return true;
    }

    // Command: DEL key
    public int Delete(string key, string rawRespCommand) // <-- NEW: requires raw command
    {
        // 1. LOG COMMAND (Write Ahead)
        if (_store.ContainsKey(key)) // Only log if the key exists to avoid useless logs
        {
            LogCommand(rawRespCommand); 
        }
        
        // 2. EXECUTE COMMAND (In-Memory)
        if (_store.TryRemove(key, out _))
        {
            return 1;
        }
        return 0;
    }
    
    // Command: GET key
    // Returns: The value if found, or null if the key does not exist.
    // DataStore.cs
    public string? Get(string key)
    {
        if (_store.TryGetValue(key, out CacheEntry? entry))
        {
            // Safely update metadata for LRU and LFU
            entry.LastAccessed = DateTime.UtcNow;
            entry.Frequency++;
        
            return entry.Value;
        }
        return null;
    }
    
    private void EvictIfNeeded()
    {
        // Only evict if the policy is not NONE and we are at or over capacity
        if (CurrentPolicy == EvictionPolicy.NONE || _store.Count < MaxKeys)
        {
            return;
        }

        // Determine the key to remove based on the configured policy
        string? keyToEvict = CurrentPolicy switch
        {
            EvictionPolicy.LRU => _store.OrderBy(pair => pair.Value.LastAccessed)
                .FirstOrDefault().Key,
        
            EvictionPolicy.LFU => _store.OrderBy(pair => pair.Value.Frequency)
                .FirstOrDefault().Key,
                                    
            _ => null // Should not happen
        };
    
        if (keyToEvict != null)
        {
            // Actually remove the key
            if (_store.TryRemove(keyToEvict, out _))
            {
                Console.WriteLine($"[!] Eviction: Removed key '{keyToEvict}' using {CurrentPolicy} policy.");
                // Note: In a real system, you might not log evicted items to AOF if they 
                // were never written there, or you might log a "cleanup" event.
            }
        }
    }
}