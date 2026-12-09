using System.Reflection;
using Cdax.Jobs;
using Cdax.Testing.ModuleContracts;

namespace Cdax.Jobs.Tests;

/// <summary>The Module.Jobs.Abstractions public API contract (doc 49 section 8).</summary>
public sealed class ModuleJobsAbstractionsApiContract : ModuleApiSurfaceContractTests
{
    protected override Assembly ModuleAssembly => typeof(RecurringJob).Assembly;

    protected override ModuleApiVersion ApiVersion => new(1, 0, 0);

    protected override string SnapshotPath => ModuleContractPaths.ApiSnapshot("Module.Jobs.Abstractions");
}
