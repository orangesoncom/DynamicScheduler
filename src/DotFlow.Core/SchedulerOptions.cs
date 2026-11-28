namespace DotFlow.Core;

/// <summary>Path dasar tempat folder data/ (artifacts, logs, db) hidup. Di-set host app pas startup.</summary>
public class DotFlowOptions
{
    /// <summary>Default ke AppContext.BaseDirectory kalau gak dikonfigurasi.</summary>
    public string BasePath { get; set; } = AppContext.BaseDirectory;
}
