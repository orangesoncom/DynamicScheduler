namespace Scheduler.Web.Services;

/// <summary>Central place for data folder paths (artifacts, logs, db).</summary>
public interface IAssetPaths
{
    string ContentRoot { get; }
    string ArtifactsRoot { get; }
    string LogsRoot { get; }
    string ArtifactDir(string artifactPath);
    string LogFile(string logFilePath);
}

public class AssetPaths : IAssetPaths
{
    public string ContentRoot { get; }
    public string ArtifactsRoot { get; }
    public string LogsRoot { get; }

    public AssetPaths(string contentRoot)
    {
        ContentRoot = contentRoot;
        ArtifactsRoot = Path.Combine(contentRoot, "data", "artifacts");
        LogsRoot = Path.Combine(contentRoot, "data", "logs");
    }

    public string ArtifactDir(string artifactPath) => Path.Combine(ArtifactsRoot, artifactPath);
    public string LogFile(string logFilePath) => Path.Combine(ContentRoot, logFilePath);
}
