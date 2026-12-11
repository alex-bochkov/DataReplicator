using DataReplicator.Replication;

namespace DataReplicator.Pages;

internal static class Display
{
    public static string Phase(PipelinePhase phase) => phase switch
    {
        PipelinePhase.AwaitingSnapshot => "Awaiting snapshot",
        PipelinePhase.CatchingUp => "Staging CDC",
        PipelinePhase.ReinitializationRequired => "Reinitialization required",
        _ => phase.ToString()
    };

    public static string PhaseClass(PipelinePhase phase) => phase switch
    {
        PipelinePhase.Streaming => "healthy",
        PipelinePhase.Retrying or PipelinePhase.ReinitializationRequired => "failing",
        _ => "neutral"
    };

    public static string Duration(TimeSpan? duration) => duration is { } lag
        ? lag.TotalDays >= 1 ? $"{(int)lag.TotalDays}d {lag.Hours}h"
        : lag.TotalHours >= 1 ? $"{(int)lag.TotalHours}h {lag.Minutes}m"
        : lag.TotalMinutes >= 1 ? $"{(int)lag.TotalMinutes}m {lag.Seconds}s"
        : $"{lag.Seconds}s"
        : "Unavailable";

    public static string Value(string? value) => value ?? "-";
}
