# StreamGuard-Streaming-Endpoint-with-Abort-Guard-
This application sets up an Express server with an endpoint (/stream) that generates an infinite stream of NDJSON (Newline Delimited JSON) objects.

1. ⚙️ Setup and Middleware
Code	Explanation
import express from "express";	Imports the Express.js framework.
import { once } from "events";	Imports the once utility from the events module, used to await a single event (like 'drain').
import net from "net";	Imports the Net module, used later to find an available port.
const app = express();	Creates an Express application instance.
function clientAbortMiddleware(req, res, next) {	Defines a middleware function to detect client disconnects.
const controller = new AbortController();	Creates a standard AbortController. The associated signal will be passed down to streaming logic.
const onClose = () => controller.abort();	A handler function that calls controller.abort(), signaling that the connection should stop work.
req.on("close", onClose);	Attaches the abort handler to the request's 'close' event (emitted when a connection is closed by the client or network error).
req.on("aborted", onClose);	Attaches the abort handler to the request's 'aborted' event (emitted when the client explicitly aborts the request).
res.on("close", onClose);	Attaches the abort handler to the response's 'close' event (a safeguard, as response is often tied to request close).
req.signal = controller.signal;	Attaches the AbortSignal to the request object (req.signal) for downstream access.
res.once("finish", () => { ... });	When the response finishes (successfully or via res.end()/res.send()), this block runs to clean up listeners.
req.off("close", onClose);	Removes the 'close' listener.
req.off("aborted", onClose);	Removes the 'aborted' listener.
res.off("close", onClose);	Removes the response 'close' listener.
next();	Passes control to the next middleware or route handler.
app.use(clientAbortMiddleware);	Registers the abort-aware middleware globally.

Export to Sheets

2. 🌊 Data Production (Async Generator)
Code	Explanation
async function* produceData(signal) {	Defines an async generator function that yields data indefinitely. It accepts an AbortSignal.
let i = 0;	Initializes a counter for the data ID.
while (true) {	Starts an infinite loop to simulate continuous data production.
if (signal && signal.aborted) { return; }	Cooperative Shutdown: Checks if the client has aborted. If so, it immediately exits the generator (stops production).
await new Promise((r) => setTimeout(r, 150));	Simulates async work (e.g., database query or heavy computation) that takes 150ms per item.
yield { id: i++, ts: new Date().toISOString(), message: "item" };	Yields (produces) the next NDJSON object.
}	

Export to Sheets

3. 📤 Streaming and Backpressure Logic
Code	Explanation
async function streamNDJSON(res, asyncIterable, signal) {	Core function for streaming. Takes the response object, the data source (async generator), and the AbortSignal.
res.setHeader("Content-Type", "application/x-ndjson; charset=utf-8");	Sets the correct NDJSON MIME type.
res.setHeader("Cache-Control", "no-cache, no-transform");	Important headers to prevent client/proxy buffering.
res.setHeader("Transfer-Encoding", "chunked");	Ensures data is sent in chunks, enabling streaming.
if (typeof res.flushHeaders === "function") { ... }	Attempts to force headers to be sent immediately so the client can start processing the connection.
try { for await (const obj of asyncIterable) {	Iterates over the items produced by the asyncIterable (our produceData generator).
if (signal && signal.aborted) break;	Abort Check: Breaks the loop if the signal is aborted, immediately stopping the stream.
const line = JSON.stringify(obj) + "\n";	Converts the JavaScript object to a JSON string and appends a newline character (\n), forming a single NDJSON line.
const ok = res.write(line);	Writes the line to the response stream. ok is false if the internal kernel buffer is full (network congestion).
if (!ok) {	Backpressure Handling: This block executes when the write buffer is full.
await Promise.race([ ... ]);	Waits for one of two events: either the write buffer drains ('drain') OR the connection is aborted (signal).
once(res, "drain")	Awaits the response 'drain' event, which signals that the buffer is clear and writing can resume.
new Promise((_, reject) => { ... })	Creates a promise that rejects if the signal aborts. This uses signal.addEventListener to watch for disconnects.
]).catch((err) => { ... });	Catches the rejection. If the error is "aborted", it is handled gracefully to stop the process.
if (signal && signal.aborted) break;	Post-Drain/Abort Check: If the loop was woken up by an abort (and the promise was caught/handled), it breaks the loop.
} } } catch (err) { ... }	Catches any errors during the loop. It ignores the custom "aborted" error to prevent logging a clean disconnect as a server issue.
} finally { try { res.end(); } catch (e) { } }	Ensures the response stream is closed with res.end() in a finally block, regardless of success or failure.

Export to Sheets

4. 🔀 Route Handler and Server Initialization
Code	Explanation
app.get("/stream", async (req, res) => {	Defines the main streaming route handler.
const signal = req.signal;	Retrieves the AbortSignal attached by the middleware.
if (signal) { ... }	Logs a message when the client disconnects, demonstrating the middleware is working.
const generator = produceData(signal);	Creates an instance of the data generator.
await streamNDJSON(res, generator, signal);	Starts the streaming process.
app.get("/", (req, res) => { ... });	A simple root route for demo instructions.
function findAvailablePort(startPort, maxPort) { ... }	A utility function using net.createServer to reliably find an open TCP port, preventing conflicts.
(async () => { ... })();	An immediately invoked async function to handle server startup.
const PORT = await findAvailablePort(startPort);	Finds an open port starting from the environment variable PORT or 3000.
const server = app.listen(PORT, () => { ... });	Starts the Express server.
process.on("SIGINT", () => { ... });	Implements a graceful shutdown that closes the server when the user presses Ctrl+C.







