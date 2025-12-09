namespace KVStore.Parser;

using System.Text;

public static class RespFormatter
{
    // Success - Used for SET, DEL when successful. Marker: +
    public static string SimpleString(string message) => $"+{message}\r\n";

    // Bulk String - Used for GET when a value is found. Marker: $
    public static string BulkString(string value) => $"${Encoding.UTF8.GetByteCount(value)}\r\n{value}\r\n";

    // Null Bulk String - Used for GET when the key is NOT found. Marker: $ and -1
    public static string NullString() => "$-1\r\n";

    // Error - Used for unsupported commands or bad arguments. Marker: -
    public static string Error(string message) => $"-Error {message}\r\n";

    // Integer - Used for commands like DEL to indicate number of keys deleted. Marker: :
    public static string Integer(int number) => $":{number}\r\n";
}