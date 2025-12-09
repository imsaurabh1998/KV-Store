using System.Text;

namespace KVStore.Parser;

public static class RespParser
{
    // A simplified parser that assumes a single, complete command array
    // is present in the input string.
    public static List<string>? ParseCommand(string respString)
    {
        // RESP is often case-insensitive for command names, but we'll parse exactly.
        
        // Remove the outer *N\r\n array marker for simplicity in this first step
        if (!respString.StartsWith("*"))
        {
            // Not a valid array command (could be a single string, but commands are arrays)
            return null;
        }

        // 1. Split the command by the delimiter \r\n
        // We use StringSplitOptions.RemoveEmptyEntries to clean up extra delimiters
        string[] parts = respString.Split("\r\n" , StringSplitOptions.RemoveEmptyEntries);

        // parts[0] will be "*3" (the array count)
        // parts[1] will be "$3" (the first bulk string length)
        // parts[2] will be "SET" (the first bulk string value)
        // ...and so on.
        
        if (parts.Length < 3) return null; // Array marker ($N) and value required

        // 2. Determine the number of arguments (N from *N)
        // parts[0] is "*3". We parse the '3'
        int numArgs = int.Parse(parts[0].Substring(1));

        List<string> commandArgs = new List<string>();
        
        // The loop starts at index 1 because index 0 is the array count (*N)
        // We iterate over the remaining parts, skipping the length marker ($M)
        for (int i = 1; i < parts.Length; i += 2)
        {
            // 3. parts[i] is the length marker (e.g., "$3")
            // parts[i+1] is the actual value (e.g., "SET")
            if (i + 1 < parts.Length)
            {
                // In a production parser, you would check the $M length against the actual string length.
                // For simplicity, we just extract the value:
                commandArgs.Add(parts[i + 1]);
            }
        }

        if (commandArgs.Count != numArgs)
        {
            // This indicates a malformed packet, but for now, we trust the count.
        }

        return commandArgs;
    }
}