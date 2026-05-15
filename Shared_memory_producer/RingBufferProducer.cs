using System;
using System.IO.MemoryMappedFiles;
using System.Text;
using System.Threading;

namespace Shared_memory_producer
{
    // IPC bilan ishlovchi professional sinf
    public class RingBufferProducer : IDisposable
    {
        // Konfiguratsiya (Consumer bilan bir xil bo'lishi shart!)
        public const string MapName = "DcEventBufferMap";
        public const int MaxMessages = 10000;
        public const int MessageLength = 512;
        public const int HeaderSize = 4;
        public static long TotalMemorySize => HeaderSize + (MaxMessages * MessageLength);

        private readonly MemoryMappedFile _mmf;
        private readonly MemoryMappedViewAccessor _accessor;
        private int _head;

        public RingBufferProducer()
        {
            _mmf = MemoryMappedFile.CreateOrOpen(MapName, TotalMemorySize);
            _accessor = _mmf.CreateViewAccessor();

            // Xotirani boshlang'ich holatga keltirish
            _accessor.Write(0, 0);
            _head = 0;
        }

        public void WriteMessage(string message)
        {
            byte[] data = Encoding.UTF8.GetBytes(message);

            if (data.Length > MessageLength - 4)
                throw new ArgumentOutOfRangeException(nameof(message), "Xabar uzunligi belgilangan o'lchamdan katta!");

            int slotIndex = _head % MaxMessages;
            int memoryOffset = HeaderSize + (slotIndex * MessageLength);

            // Xotiraga yozish: avval ma'lumot, keyin uzunlik, oxirida indeks
            _accessor.Write(memoryOffset, data.Length);
            _accessor.WriteArray(memoryOffset + 4, data, 0, data.Length);

            _head++;
            _accessor.Write(0, _head);
        }

        public void Dispose()
        {
            _accessor?.Dispose();
            _mmf?.Dispose();
            GC.SuppressFinalize(this);
        }
    }
}