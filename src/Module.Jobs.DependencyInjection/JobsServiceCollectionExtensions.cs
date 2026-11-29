using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Module.Jobs.DependencyInjection;

public static class JobsServiceCollectionExtensions
{
    /// <summary>
    /// Registers the poller, scheduler and hosted service. The host must also register an <see cref="IJobStore"/> (for example
    /// <c>PostgresJobStore</c>) and a <see cref="TimeProvider"/>. Components register their <see cref="IJobHandler"/>s and
    /// <see cref="RecurringJob"/>s.
    /// </summary>
    public static IServiceCollection AddModuleJobs(this IServiceCollection services)
    {
        services.TryAddSingleton(new JobPollerOptions());
        services.TryAddSingleton<RecurringJobScheduler>();
        services.TryAddSingleton<JobPoller>();
        services.AddHostedService<JobPollerService>();
        return services;
    }
}
