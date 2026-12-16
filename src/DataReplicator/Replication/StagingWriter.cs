using System.Security.Cryptography;

namespace DataReplicator.Replication;

// Hash bytes from the encoder independently of the file that receives them.
// A damaged but still decodable integer or text value must not be accepted.
internal sealed class StagingWriter : BinaryWriter
{
    private readonly HashSink sink;
    public StagingWriter(FileStream file) : this(new HashSink(file)) { }
    private StagingWriter(HashSink sink) : base(new BufferedStream(sink, 64 * 1024), TransactionCodec.Utf8) =>
        this.sink = sink;

    public long Offset => OutStream.Position;

    public byte[] Checksum()
    {
        Flush();
        return sink.Digest.GetCurrentHash();
    }

    // Disposing the writer closes only the hashing layer. The caller keeps
    // ownership of the private file and can read it after sealing the stream.
    private sealed class HashSink(FileStream file) : Stream
    {
        public IncrementalHash Digest { get; } = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        public override bool CanRead => false;
        public override bool CanWrite => true;
        public override bool CanSeek => file.CanSeek;
        public override long Length => file.Length;
        public override long Position { get => file.Position; set => throw new NotSupportedException(); }
        public override void Flush() => file.Flush();
        public override void Write(byte[] buffer, int offset, int count) => Write(buffer.AsSpan(offset, count));

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            Digest.AppendData(buffer);
            file.Write(buffer);
        }

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (disposing) Digest.Dispose();
            base.Dispose(disposing);
        }
    }
}
