import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;

public class ReplicaConnection {
    private final Socket socket;
    private final InputStream inputStream;
    private final OutputStream outputStream;
    // Updated by the replica's own connection thread, read by WAIT on another thread.
    private volatile long offset;
    public volatile boolean ack=false;

    public ReplicaConnection(Socket socket) throws Exception {
        this.socket = socket;
        this.inputStream = socket.getInputStream();
        this.outputStream = socket.getOutputStream();
        this.offset = 0;
    }

    public ReplicaConnection(Socket socket, InputStream inputStream, OutputStream outputStream) {
        this.socket = socket;
        this.inputStream = inputStream;
        this.outputStream = outputStream;
        this.offset = 0;
    }

    // Writes to a replica come from several threads (SET propagation, WAIT's GETACK),
    // so they are serialized here to stop commands from interleaving on the wire.
    public synchronized void write(byte[] bytes) throws IOException {
        outputStream.write(bytes);
        outputStream.flush();
    }

    public Socket getSocket() {
        return socket;
    }

    public InputStream getInputStream() {
        return inputStream;
    }

    public OutputStream getOutputStream() {    
        return outputStream;
    }

    public long getOffset() {
        return offset;
    }

    public boolean getack(){
        return ack;
    }

    public void setack(boolean ack_or_not){
        this.ack =ack_or_not;
    }

    public void setOffset(long offset) {
        this.offset = offset;
    }
}
