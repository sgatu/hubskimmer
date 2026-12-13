using System;
using System.Threading;
using System.Threading.Tasks;

namespace HubSkimmer
{
    /// <summary>
    /// Connection, date windows and the body filter: settings.conf and/or the command line (SettingsLoader).
    /// What stays code:
    ///   Jumps.cs       what a window is, and read tuning. Each window is binary-searched per partition.
    ///   Filters.cs     the Keep rule for events that passed the body filter.
    ///   DateSeeker.cs  the clock the search compares (broker enqueued time).
    /// </summary>
    internal static class Program
    {
        private static async Task<int> Main(string[] args)
        {
            try
            {
                DateSeeker.SelfCheck();
                EventJsonWriter.SelfCheck();
                BodyDecoder.SelfCheck();

                if (!SettingsLoader.TryLoad(args, out AppSettings? settings) || settings == null)
                    return 0;

                using var cancel = new CancellationTokenSource();
                Console.CancelKeyPress += (_, eventArgs) =>
                {
                    eventArgs.Cancel = true;
                    cancel.Cancel();
                    Console.Error.WriteLine("Cancelling...");
                };

                await SkimRunner.RunAsync(settings, cancel.Token);
                return 0;
            }
            catch (SettingsException ex)
            {
                Console.Error.WriteLine(ex.Message);
                Console.Error.WriteLine();
                SettingsLoader.PrintUsage();
                return 1;
            }
            catch (OperationCanceledException)
            {
                Console.Error.WriteLine("Stopped. Output may be partial.");
                return 130;
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine(ex);
                return 2;
            }
        }
    }
}
