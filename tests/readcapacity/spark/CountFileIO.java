import java.io.EOFException;
import java.io.IOException;
import java.util.Objects;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.RangeReadable;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.spark.TaskContext;

// Restrict speculative transfer when Parquet jumps between selected row groups.
// Iceberg's regular S3 stream can read to the end of the object on every seek.
public final class CountFileIO extends S3FileIO {
    static final String REFRESH = "constructdb.count.refresh";

    @Override public InputFile newInputFile(String path) {
        return bounded(super.newInputFile(path));
    }

    @Override public InputFile newInputFile(String path, long size) {
        return bounded(super.newInputFile(path, size));
    }

    private static InputFile bounded(InputFile file) {
        if (!file.location().endsWith(".parquet")) return file;
        return new InputFile() {
            @Override public String location() { return file.location(); }
            @Override public boolean exists() { return file.exists(); }
            @Override public long getLength() { return file.getLength(); }
            @Override public SeekableInputStream newStream() {
                var context = TaskContext.get();
                String tag = context == null ? null : context.getLocalProperty(REFRESH);
                if (tag != null && !file.location().startsWith(context.getLocalProperty(REFRESH + ".root")))
                    tag = null;
                return new Window(file.newStream(), file.getLength(), tag);
            }
        };
    }

    static final class Window extends SeekableInputStream {
        private final RangeReadable source;
        private final long size;
        private final String tag;
        private final byte[] buffer;
        private long position, start = -1, transferred, requests;
        private int buffered;
        private boolean closed;

        Window(SeekableInputStream stream, long size, String tag) {
            this.source = (RangeReadable) stream;
            this.size = size;
            this.tag = tag;
            // Full scans read consecutive groups. Selective reads only fetch
            // a short header or the actual requested column chunk.
            buffer = new byte[(int) Math.min(size, tag == null ? 524288 : 8192)];
        }

        @Override public long getPos() { return position; }

        @Override public void seek(long next) throws IOException {
            if (next < 0) throw new EOFException("Negative position");
            position = next;
        }

        private boolean availableWindow() throws IOException {
            if (closed) throw new IOException("Closed count stream");
            if (position >= size) return false;
            if (position < start || position >= start + buffered) {
                int n = (int) Math.min(size-position, buffer.length);
                source.readFully(position, buffer, 0, n);
                transferred += n;
                requests++;
                start = position;
                buffered = n;
            }
            return true;
        }

        @Override public long skip(long count) {
            long n = Math.max(0L, Math.min(size-position, count));
            position += n;
            return n;
        }

        @Override public int read() throws IOException {
            if (!availableWindow()) return -1;
            return buffer[(int)(position++ - start)] & 255;
        }

        @Override public int read(byte[] dest, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, dest.length);
            if (closed) throw new IOException("Closed count stream");
            if (length == 0) return 0;
            if (position >= size) return -1;
            if (length >= buffer.length && (position < start || position >= start+buffered)) {
                int n = (int) Math.min(length, size-position);
                source.readFully(position, dest, offset, n);
                requests++;
                transferred += n;
                position += n;
                return n;
            }
            if (!availableWindow()) return -1;
            int index = (int)(position-start);
            int n = Math.min(buffered-index, length);
            System.arraycopy(buffer,index,dest,offset,n);
            position += n;
            return n;
        }

        @Override public void close() throws IOException {
            if (closed) return;
            closed = true;
            source.close();
            if (tag != null && requests > 0)
                System.out.printf("COUNT_RANGES test=%s requests=%d bytes=%d%n",
                    tag, requests, transferred);
        }
    }
}
