using System.IO.Compression;

namespace Scheduler.Web.Api;

/// <summary>Ngurus upload/ekstraksi artifact zip ke data/artifacts/{jobId}.</summary>
public static class ArtifactStore
{
    public static async Task<(string ArtifactPath, string? EntryFile)> ExtractZipAsync(
        IFormFile zip, Guid jobId, IWebHostEnvironment env, ILogger logger, bool replace = false)
    {
        if (!zip.FileName.EndsWith(".zip", StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException("Artifact must be a .zip file.");

        var artifactsRoot = Path.Combine(env.ContentRootPath, "data", "artifacts");
        var jobDir = Path.Combine(artifactsRoot, jobId.ToString());

        if (replace && Directory.Exists(jobDir))
            Directory.Delete(jobDir, recursive: true);

        Directory.CreateDirectory(jobDir);

        var tempZip = Path.Combine(Path.GetTempPath(), $"{Guid.NewGuid()}.zip");
        try
        {
            await using (var fs = File.Create(tempZip))
                await zip.CopyToAsync(fs);

            using var archive = ZipFile.OpenRead(tempZip);

            // Proteksi zip-slip: pastiin tiap entry tetap di dalam folder job
            var jobDirFull = Path.GetFullPath(jobDir);
            foreach (var entry in archive.Entries)
            {
                var destFull = Path.GetFullPath(Path.Combine(jobDirFull, entry.FullName));
                if (!destFull.StartsWith(jobDirFull + Path.DirectorySeparatorChar) && destFull != jobDirFull)
                    throw new InvalidOperationException($"Illegal zip entry path: {entry.FullName}");
            }

            archive.ExtractToDirectory(jobDir, overwriteFiles: true);
        }
        finally
        {
            try { File.Delete(tempZip); } catch { }
        }

        // Bikin native executable jadi runnable di Linux/macOS
        if (!OperatingSystem.IsWindows())
        {
            foreach (var file in Directory.EnumerateFiles(jobDir, "*", SearchOption.AllDirectories))
            {
                try
                {
                    if (!file.EndsWith(".dll") && !file.EndsWith(".json") && !file.EndsWith(".xml")
                        && !file.EndsWith(".txt") && !file.EndsWith(".md") && !file.EndsWith(".pdb"))
                    {
                        File.SetUnixFileMode(file,
                            UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute |
                            UnixFileMode.GroupRead | UnixFileMode.GroupExecute |
                            UnixFileMode.OtherRead | UnixFileMode.OtherExecute);
                    }
                }
                catch { /* usaha terbaik aja buat file yang gak punya unix mode */ }
            }
        }

        logger.LogInformation("Artifact for job {JobId} extracted to {Dir} ({Entries} entries, {Size} bytes)",
            jobId, jobDir, 0, zip.Length);

        return (jobId.ToString(), null);
    }
}
