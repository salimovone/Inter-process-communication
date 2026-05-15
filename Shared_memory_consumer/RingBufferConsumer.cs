using System;
using System.IO.MemoryMappedFiles;
using System.Text;
using System.Threading;

namespace Shared_memory_consumer
{
    // IPC orqali xabarlarni xavfsiz va xotiradan joy olmasdan (Zero-Allocation) o'qiydigan sinf
    public class RingBufferConsumer : IDisposable
    {
        // Konfiguratsiya (Producer bilan bir xil bo'lishi shart!)
        public const string MapName = "DcEventBufferMap";
        public const int MaxMessages = 10000;
        public const int MessageLength = 512;
        public const int HeaderSize = 4;

        private MemoryMappedFile _mmf;
        private MemoryMappedViewAccessor _accessor;
        private int _localTail;
        private bool _isConnected;

        // Zero-Allocation uchun asosiy qurol: Qayta ishlatiladigan bufer
        private readonly byte[] _readBuffer;

        public RingBufferConsumer()
        {
            _readBuffer = new byte[MessageLength];
        }

        public bool TryConnect()
        {
            if (_isConnected) return true;

            try
            {
                _mmf = MemoryMappedFile.OpenExisting(MapName);
                _accessor = _mmf.CreateViewAccessor();
                _localTail = _accessor.ReadInt32(0); // Eng oxirgi indeksni o'qib olish
                _isConnected = true;
                return true;
            }
            catch
            {
                return false;
            }
        }

        public delegate void MessageReceivedHandler(string message, int droppedLogsCount);

        public void Listen(MessageReceivedHandler onMessageReceived, ref bool isRunning)
        {
            if (!_isConnected) throw new InvalidOperationException("Avval TryConnect() orqali ulaning!");

            while (isRunning)
            {
                int currentHead = _accessor.ReadInt32(0);
                int dropCount = 0;

                if (_localTail < currentHead)
                {
                    // Overrun (Tiqilinch) himoyasi
                    if (currentHead - _localTail > MaxMessages)
                    {
                        dropCount = (currentHead - _localTail) - MaxMessages;
                        _localTail = currentHead - MaxMessages;
                    }

                    int slotIndex = _localTail % MaxMessages;
                    int memoryOffset = HeaderSize + (slotIndex * MessageLength);

                    int length = _accessor.ReadInt32(memoryOffset);
                    if (length > 0 && length <= MessageLength - 4)
                    {
                        // Yangi massiv yaratmasdan, avvalgi array ustiga yozib o'qiymiz (GC Allocation = 0)
                        _accessor.ReadArray(memoryOffset + 4, _readBuffer, 0, length);
                        string message = Encoding.UTF8.GetString(_readBuffer, 0, length);

                        onMessageReceived?.Invoke(message, dropCount);
                    }

                    _localTail++;
                }
                else
                {
                    // Yangi log yo'q bo'lsa yengil kutish
                    Thread.SpinWait(100);
                }
            }
        }

        public void Dispose()
        {
            _accessor?.Dispose();
            _mmf?.Dispose();
            GC.SuppressFinalize(this);
        }
    }
}