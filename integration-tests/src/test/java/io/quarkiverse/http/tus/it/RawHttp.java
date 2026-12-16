package io.quarkiverse.http.tus.it;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

import io.restassured.RestAssured;

/** Requests that no HTTP client would send, or whose connection matters. */
final class RawHttp {

    private RawHttp() {
    }

    private static void write(OutputStream out, String requestLineAndHeaders, int contentLength, byte[] body)
            throws IOException {
        out.write((requestLineAndHeaders + "\r\nHost: localhost\r\nContent-Length: " + contentLength + "\r\n\r\n")
                .getBytes(StandardCharsets.US_ASCII));
        out.write(body);
        out.flush();
    }

    /** Sends the beginning of a body, then goes away. */
    static void hangUp(String requestLineAndHeaders, int contentLength, byte[] beginning) throws Exception {
        try (Socket socket = new Socket("localhost", RestAssured.port)) {
            write(socket.getOutputStream(), requestLineAndHeaders, contentLength, beginning);
            Thread.sleep(300);
        }
    }

    /**
     * Sends a request, and then OPTIONS on the same connection.
     *
     * @return the status of both answers; the second one is missing if the server closed the connection
     */
    static String statusThenOptions(String requestLineAndHeaders, byte[] body) throws IOException {
        try (Socket socket = new Socket("localhost", RestAssured.port)) {
            socket.setSoTimeout(5_000);
            write(socket.getOutputStream(), requestLineAndHeaders, body.length, body);
            BufferedReader in = reader(socket);
            String first = status(in);
            write(socket.getOutputStream(), "OPTIONS /tus HTTP/1.1", 0, new byte[0]);
            return first + " " + status(in);
        }
    }

    /** Sends a body without saying how long it is. */
    static int chunked(String requestLineAndHeaders, byte[] body) throws IOException {
        try (Socket socket = new Socket("localhost", RestAssured.port)) {
            socket.setSoTimeout(5_000);
            OutputStream out = socket.getOutputStream();
            out.write((requestLineAndHeaders + "\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n"
                    + Integer.toHexString(body.length) + "\r\n").getBytes(StandardCharsets.US_ASCII));
            out.write(body);
            out.write("\r\n0\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            out.flush();
            return Integer.parseInt(status(reader(socket)));
        }
    }

    /** Sends the body only after the server has asked for it. Returns the status of both answers. */
    static String afterContinue(String requestLineAndHeaders, byte[] body) throws IOException {
        try (Socket socket = new Socket("localhost", RestAssured.port)) {
            socket.setSoTimeout(5_000);
            BufferedReader in = reader(socket);
            write(socket.getOutputStream(), requestLineAndHeaders + "\r\nExpect: 100-continue", body.length, new byte[0]);
            String first = status(in);
            socket.getOutputStream().write(body);
            socket.getOutputStream().flush();
            return first + " " + status(in);
        }
    }

    private static BufferedReader reader(Socket socket) throws IOException {
        return new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
    }

    private static String status(BufferedReader in) throws IOException {
        String statusLine = in.readLine();
        int length = 0;
        for (String line = in.readLine(); line != null && !line.isEmpty(); line = in.readLine()) {
            if (line.toLowerCase().startsWith("content-length:")) {
                length = Integer.parseInt(line.substring(15).trim());
            }
        }
        in.skip(length);
        return statusLine == null ? "closed" : statusLine.split(" ")[1];
    }
}
