using System;
using System.IO.MemoryMappedFiles;
using System.Text;
using System.Threading;

namespace Shared_memory_producer
{
    class Program
    {
        static void Main(string[] args)
        {
            Console.Title = "Inter-Process Connection (Producer)";
            Console.WriteLine("Producer ishga tushdi... (To'xtatish uchun Ctrl+C bosing)");

            using (var producer = new RingBufferProducer())
            {
                int count = 0;
                bool isRunning = true;

                // Dastur to'xtatilganda xotirani xavfsiz tozalash
                Console.CancelKeyPress += (sender, e) =>
                {
                    e.Cancel = true;
                    isRunning = false;
                };

                while (isRunning)
                {
                    count++;
                    string logMessage = $"[ETW] ID: {count} | Vaqt: {DateTime.Now:HH:mm:ss.ffffff} | Tizim eventi ushlandi.";

                    producer.WriteMessage(logMessage);

                    Thread.SpinWait(1000);
                }

                Console.WriteLine("\nProducer xavfsiz to'xtatildi.");
            }
        }
    }
}
