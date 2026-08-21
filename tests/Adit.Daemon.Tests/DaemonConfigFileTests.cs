using Adit.Daemon.Services;

namespace Adit.Daemon.Tests;

[Collection(EnvironmentVariableCollection.Name)]
public sealed class DaemonConfigFileTests : IDisposable
{
    private readonly string tempRoot;
    private readonly string? originalConfigPath;

    public DaemonConfigFileTests()
    {
        tempRoot = Path.Combine(Path.GetTempPath(), $"adit-config-tests-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        originalConfigPath = Environment.GetEnvironmentVariable("ADIT_CONFIG_PATH");
    }

    public void Dispose()
    {
        Environment.SetEnvironmentVariable("ADIT_CONFIG_PATH", originalConfigPath);
        try
        {
            Directory.Delete(tempRoot, true);
        }
        catch
        {
        }
    }

    [Theory]
    [InlineData("ADIT_DEFAULT_NAME_CONTAINS")]
    [InlineData("defaultNameContains")]
    [InlineData("default_name_contains")]
    [InlineData("DEFAULTNAMECONTAINS")]
    public void Read_MatchesKeysLoosely(string key)
    {
        // The file is hand-edited, so failing silently over a naming convention would be a poor
        // way to spend someone's afternoon.
        var config = Load($$"""{ "{{key}}": "MyPhone" }""");

        Assert.Equal("MyPhone", config.Read("ADIT_DEFAULT_NAME_CONTAINS"));
    }

    [Fact]
    public void Read_CoercesNonStringScalars()
    {
        var config = Load("""{ "syncIntervalSeconds": 99, "enableWindowsToasts": false }""");

        Assert.Equal("99", config.Read("ADIT_SYNC_INTERVAL_SECONDS"));
        Assert.Equal("false", config.Read("ADIT_ENABLE_WINDOWS_TOASTS"));
    }

    [Fact]
    public void Read_AcceptsCommentsAndTrailingCommas()
    {
        var config = Load(
            """
            {
                // hand-edited files pick up comments
                "defaultNameContains": "MyPhone",
            }
            """);

        Assert.Equal("MyPhone", config.Read("ADIT_DEFAULT_NAME_CONTAINS"));
    }

    [Fact]
    public void Read_IgnoresNestedValues()
    {
        var config = Load("""{ "nested": { "a": 1 }, "list": [1, 2], "defaultNameContains": "MyPhone" }""");

        Assert.Null(config.Read("ADIT_NESTED"));
        Assert.Null(config.Read("ADIT_LIST"));
        Assert.Equal("MyPhone", config.Read("ADIT_DEFAULT_NAME_CONTAINS"));
    }

    [Fact]
    public void Load_TreatsAMalformedFileAsEmptyRatherThanFailingToBoot()
    {
        var config = Load("{ this is not json");

        Assert.Null(config.Read("ADIT_DEFAULT_NAME_CONTAINS"));

        // The path is still reported so the broken file can be found and fixed.
        Assert.NotNull(config.Path);
    }

    [Fact]
    public void Load_ReturnsNoPathWhenNoFileExists()
    {
        Environment.SetEnvironmentVariable("ADIT_CONFIG_PATH", Path.Combine(tempRoot, "absent.json"));

        var config = DaemonConfigFile.Load();

        Assert.Null(config.Path);
        Assert.Null(config.Read("ADIT_DEFAULT_NAME_CONTAINS"));
    }

    [Fact]
    public void EnvironmentWinsOverTheFile()
    {
        var original = Environment.GetEnvironmentVariable("ADIT_DEFAULT_NAME_CONTAINS");
        try
        {
            WriteConfig("""{ "defaultNameContains": "FromFile" }""");
            Environment.SetEnvironmentVariable("ADIT_DEFAULT_NAME_CONTAINS", "FromEnvironment");

            var options = DaemonOptions.FromEnvironment();

            Assert.Equal("FromEnvironment", options.DefaultNameContains);
        }
        finally
        {
            Environment.SetEnvironmentVariable("ADIT_DEFAULT_NAME_CONTAINS", original);
        }
    }

    [Fact]
    public void FileAppliesWhenTheEnvironmentIsSilent()
    {
        var original = Environment.GetEnvironmentVariable("ADIT_DEFAULT_NAME_CONTAINS");
        try
        {
            Environment.SetEnvironmentVariable("ADIT_DEFAULT_NAME_CONTAINS", null);
            WriteConfig("""{ "defaultNameContains": "FromFile", "syncIntervalSeconds": 99 }""");

            var options = DaemonOptions.FromEnvironment();

            Assert.Equal("FromFile", options.DefaultNameContains);
            Assert.Equal(99, options.SyncIntervalSeconds);
            Assert.NotNull(options.ConfigFilePath);
        }
        finally
        {
            Environment.SetEnvironmentVariable("ADIT_DEFAULT_NAME_CONTAINS", original);
        }
    }

    private DaemonConfigFile Load(string json)
    {
        WriteConfig(json);
        return DaemonConfigFile.Load();
    }

    private void WriteConfig(string json)
    {
        var path = Path.Combine(tempRoot, "adit.json");
        File.WriteAllText(path, json);
        Environment.SetEnvironmentVariable("ADIT_CONFIG_PATH", path);
    }
}
