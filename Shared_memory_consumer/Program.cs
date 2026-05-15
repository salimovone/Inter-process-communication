using System;
using System.IO.MemoryMappedFiles;
using System.Text;
using System.Threading;

namespace Shared_memory_consumer
{
    class Program
    {
        const int MaxMessages = 10000;
        const int MessageLength = 512;
        const int HeaderSize = 4;

        static void Main(string[] args)
        {
            Console.Title = "DC Event Tracer (Consumer)";

            MemoryMappedFile mmf = null;
            while (mmf == null)
            {
                try { mmf = MemoryMappedFile.OpenExisting("DcEventBufferMap"); }
                catch { Thread.Sleep(500); }
            }

            Console.WriteLine("Ulanish muvaffaqiyatli! Loglar o'qilmoqda...\n");

            using (MemoryMappedViewAccessor accessor = mmf.CreateViewAccessor())
            {
                int localTail = accessor.ReadInt32(0);

                int logCount = 0;

                while (true)
                {
                    int currentHead = accessor.ReadInt32(0);

                    if (localTail < currentHead)
                    {
                        if (currentHead - localTail > MaxMessages)
                        {
                            Console.ForegroundColor = ConsoleColor.Red;
                            Console.WriteLine($"[OGOHLANTIRISH] Tiqilinch! {currentHead - localTail} ta log tashlab yuborildi.");
                            Console.ResetColor();
                            localTail = currentHead - MaxMessages;
                        }

                        int slotIndex = localTail % MaxMessages;
                        int memoryOffset = HeaderSize + (slotIndex * MessageLength);

                        int length = accessor.ReadInt32(memoryOffset);
                        if (length > 0 && length <= MessageLength - 4)
                        {
                            byte[] buffer = new byte[length];
                            accessor.ReadArray(memoryOffset + 4, buffer, 0, length);
                            string logMessage = Encoding.UTF8.GetString(buffer);
                            logCount++;

                            if (logCount % 1000 == 0)
                                Console.WriteLine($"[TRACER] {logMessage}");
                        }

                        localTail++;
                    }
                    else
                    {
                        Thread.SpinWait(100);
                    }
                }
            }
        }
    }
}