using System.Text.Json;

namespace Adit.Daemon.Services;

/// <summary>
/// Optional JSON settings file read underneath the environment, so environment variables always
/// win over anything on disk.
/// </summary>
/// <remarks>
/// Environment variables alone are awkward for a daemon meant to run continuously: they live and
/// die with the shell that set them, and a logon-triggered scheduled task inherits none of them.
///
/// Keys are matched loosely so all of `ADIT_ENABLE_ANCS_BY_DEFAULT`, `enableAncsByDefault` and
/// `enable_ancs_by_default` refer to the same setting -- the file is hand-edited, and failing
/// silently over a naming convention is a poor way to spend someone's afternoon.
/// </remarks>
public sealed class DaemonConfigFile
{
    private static readonly DaemonConfigFile Empty = new(null, new Dictionary<string, string>());

    private readonly IReadOnlyDictionary<string, string> values;

    private DaemonConfigFile(string? path, IReadOnlyDictionary<string, string> values)
    {
        Path = path;
        this.values = values;
    }

    /// <summary>The file that was actually loaded, or null when none was found.</summary>
    public string? Path { get; }

    public static string DefaultPath => System.IO.Path.Combine(
        Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
        "Adit",
        "adit.json");

    public static DaemonConfigFile Load()
    {
        var path = Environment.GetEnvironmentVariable("ADIT_CONFIG_PATH");
        path = string.IsNullOrWhiteSpace(path) ? DefaultPath : path.Trim();

        if (!File.Exists(path))
        {
            return Empty;
        }

        try
        {
            using var document = JsonDocument.Parse(
                File.ReadAllText(path),
                new JsonDocumentOptions
                {
                    AllowTrailingCommas = true,
                    CommentHandling = JsonCommentHandling.Skip
                });

            if (document.RootElement.ValueKind != JsonValueKind.Object)
            {
                return Empty;
            }

            var values = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var property in document.RootElement.EnumerateObject())
            {
                if (property.Value.ValueKind is JsonValueKind.Null
                    or JsonValueKind.Object
                    or JsonValueKind.Array)
                {
                    continue;
                }

                values[NormalizeKey(property.Name)] = property.Value.ValueKind switch
                {
                    JsonValueKind.True => "true",
                    JsonValueKind.False => "false",
                    JsonValueKind.String => property.Value.GetString() ?? string.Empty,
                    _ => property.Value.GetRawText()
                };
            }

            return new DaemonConfigFile(path, values);
        }
        catch (Exception)
        {
            // A malformed config must not stop the daemon booting on defaults; the resolved path
            // is surfaced through /v1/doctor so the file can be found and fixed.
            return new DaemonConfigFile(path, new Dictionary<string, string>());
        }
    }

    public string? Read(string environmentVariableName)
    {
        return values.TryGetValue(NormalizeKey(environmentVariableName), out var value)
            && !string.IsNullOrWhiteSpace(value)
                ? value
                : null;
    }

    private static string NormalizeKey(string key)
    {
        var trimmed = key.Trim();
        if (trimmed.StartsWith("ADIT_", StringComparison.OrdinalIgnoreCase))
        {
            trimmed = trimmed[5..];
        }

        return trimmed.Replace("_", string.Empty).Replace("-", string.Empty).ToLowerInvariant();
    }
}
