using System;
using System.IO.MemoryMappedFiles;
using System.Text;
using System.Threading;

namespace Shared_memory_consumer
{
    class Program
    {
        static void Main(string[] args)
        {
            Console.Title = "Inter-Process Connection (Consumer)";
            Console.WriteLine("Producer kutilmoqda... (To'xtatish uchun Ctrl+C bosing)");

            using (var consumer = new RingBufferConsumer())
            {
                bool isRunning = true;

                // Dastur to'xtatilganda yopish signali
                Console.CancelKeyPress += (sender, e) =>
                {
                    e.Cancel = true;
                    isRunning = false;
                };

                // Producer ulanishini kutamiz
                while (!consumer.TryConnect() && isRunning)
                {
                    Thread.Sleep(500);
                }

                if (!isRunning) return;

                Console.WriteLine("Ulanish muvaffaqiyatli! Loglar o'qilmoqda...\n");

                int totalRead = 0;

                // Delegat orqali loglarni qabul qilib olamiz
                consumer.Listen((message, dropCount) =>
                {
                    if (dropCount > 0)
                    {
                        Console.ForegroundColor = ConsoleColor.Red;
                        Console.WriteLine($"[OGOHLANTIRISH] Tiqilinch! {dropCount} ta log tashlab yuborildi.");
                        Console.ResetColor();
                    }

                    totalRead++;

                    // Ekran qotib qolmasligi uchun har 1000 ta logda chiqarish
                    if (totalRead % 1000 == 0)
                    {
                        Console.WriteLine($"[TRACER] {message}");
                    }
                }, ref isRunning);

                Console.WriteLine("\nConsumer xavfsiz to'xtatildi.");
            }
        }
    }
}