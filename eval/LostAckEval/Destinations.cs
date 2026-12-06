using DurableAgentRuns;
using Microsoft.Data.Sqlite;

namespace LostAckEval;

/// <summary>A destination with a hook between recording the key and writing the effect.</summary>
public abstract class Destination(string directory, Action midWrite) : IChangeLog
{
    protected string Directory { get; } = directory;
    protected Action MidWrite { get; } = midWrite;

    public abstract Task<string> ApplyOnceAsync(string operationId, string plan);
    public abstract int CountEffects();

    public static Destination Create(string kind, string directory, Action midWrite) => kind switch
    {
        "no-key" => new NoKey(directory, midWrite),
        "claim-then-write" => new ClaimThenWrite(directory, midWrite),
        "one-transaction" => new OneTransaction(directory, midWrite),
        _ => throw new ArgumentException(kind)
    };
}

public abstract class FileDestination(string directory, Action midWrite) : Destination(directory, midWrite)
{
    private string Log => Path.Combine(Directory, "effects.log");

    protected void Write(string operationId) => File.AppendAllText(Log, operationId + "\n");

    public override int CountEffects() => File.Exists(Log) ? File.ReadAllLines(Log).Length : 0;
}

public sealed class NoKey(string directory, Action midWrite) : FileDestination(directory, midWrite)
{
    public override Task<string> ApplyOnceAsync(string operationId, string plan)
    {
        MidWrite();
        Write(operationId);
        return Task.FromResult($"applied:{operationId}");
    }
}

public sealed class ClaimThenWrite(string directory, Action midWrite) : FileDestination(directory, midWrite)
{
    public override Task<string> ApplyOnceAsync(string operationId, string plan)
    {
        string claim = Path.Combine(Directory, operationId + ".claim");
        if (!File.Exists(claim))
        {
            using (new FileStream(claim, FileMode.CreateNew)) { }
            MidWrite(); // the key is recorded, the effect is not
            Write(operationId);
        }
        return Task.FromResult($"applied:{operationId}");
    }
}

public sealed class OneTransaction(string directory, Action midWrite) : Destination(directory, midWrite)
{
    public override async Task<string> ApplyOnceAsync(string operationId, string plan)
    {
        await using var db = Open();
        await using var tx = db.BeginTransaction();

        if (Run(db, tx, "INSERT OR IGNORE INTO operations (id) VALUES ($id)", operationId) == 1)
        {
            MidWrite(); // not committed yet, so a crash here rolls the key back
            Run(db, tx, "INSERT INTO effects (operation_id) VALUES ($id)", operationId);
        }

        await tx.CommitAsync();
        return $"applied:{operationId}";
    }

    public override int CountEffects()
    {
        using var db = Open();
        using var command = db.CreateCommand();
        command.CommandText = "SELECT COUNT(*) FROM effects";
        return Convert.ToInt32(command.ExecuteScalar());
    }

    private SqliteConnection Open()
    {
        var db = new SqliteConnection($"Data Source={Path.Combine(Directory, "destination.db")};Pooling=False");
        db.Open();
        using var command = db.CreateCommand();
        command.CommandText =
            "CREATE TABLE IF NOT EXISTS operations (id TEXT PRIMARY KEY);" +
            "CREATE TABLE IF NOT EXISTS effects (operation_id TEXT NOT NULL);";
        command.ExecuteNonQuery();
        return db;
    }

    private static int Run(SqliteConnection db, SqliteTransaction tx, string sql, string id)
    {
        using var command = db.CreateCommand();
        command.Transaction = tx;
        command.CommandText = sql;
        command.Parameters.AddWithValue("$id", id);
        return command.ExecuteNonQuery();
    }
}
