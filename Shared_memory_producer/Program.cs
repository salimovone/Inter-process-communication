using System;
using System.IO.MemoryMappedFiles;
using System.Text;
using System.Threading;

namespace Shared_memory_producer
{
    class Program
    {
        const int MaxMessages = 10000;
        const int MessageLength = 512;
        const int HeaderSize = 4;

        static void Main(string[] args)
        {
            Console.Title = "ETW Client (Producer)";

            long totalMemorySize = HeaderSize + (MaxMessages * MessageLength);
            int count = 0;

            using (MemoryMappedFile mmf = MemoryMappedFile.CreateOrOpen("DcEventBufferMap", totalMemorySize))
            using (MemoryMappedViewAccessor accessor = mmf.CreateViewAccessor())
            {
                accessor.Write(0, 0);
                int head = 0;

                while (true)
                {
                    count++;
                    string logMessage = $"[ETW] ID: {count} | Vaqt: {DateTime.Now:HH:mm:ss.ffffff} | Tizim eventi muvaffaqiyatli ushlandi.";
                    byte[] data = Encoding.UTF8.GetBytes(logMessage);

                    if (data.Length > MessageLength - 4)
                        throw new Exception("Xabar belgilangan o'lchamdan katta!");

                    int slotIndex = head % MaxMessages;
                    int memoryOffset = HeaderSize + (slotIndex * MessageLength);

                    accessor.Write(memoryOffset, data.Length);
                    accessor.WriteArray(memoryOffset + 4, data, 0, data.Length);

                    head++;
                    accessor.Write(0, head);

                    Thread.SpinWait(1000);
                }
            }
        }
    }
}
