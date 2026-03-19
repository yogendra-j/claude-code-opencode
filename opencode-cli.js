#!/usr/bin/env node

const BASE_URL = process.env.OPENCODE_URL || "http://localhost:4096";

const DEFAULTS = {
	agent: "plan",
	provider: "openai",
	model: "gpt-5.4",
	variant: "high",
};

// --- Arg parsing ---

function parseArgs(argv) {
	const args = argv.slice(2);
	const command = args[0];
	const flags = {};
	const positional = [];

	for (let i = 1; i < args.length; i++) {
		if (args[i].startsWith("--") && i + 1 < args.length && !args[i + 1].startsWith("--")) {
			flags[args[i].slice(2)] = args[i + 1];
			i++;
		} else if (!args[i].startsWith("--")) {
			positional.push(args[i]);
		}
	}

	return { command, flags, positional };
}

// --- API helpers ---

async function api(method, path, body, dir) {
	const headers = {};
	if (body) headers["Content-Type"] = "application/json";
	if (dir) headers["x-opencode-directory"] = dir;

	const res = await fetch(`${BASE_URL}${path}`, {
		method,
		headers,
		body: body ? JSON.stringify(body) : undefined,
	});

	if (!res.ok) {
		const text = await res.text().catch(() => "");
		throw new Error(`${method} ${path} → ${res.status}: ${text}`);
	}

	if (res.status === 204) return null;
	return res.json();
}

function buildPromptBody(text, flags) {
	return {
		agent: flags.agent || DEFAULTS.agent,
		model: {
			providerID: flags.provider || DEFAULTS.provider,
			modelID: flags.model || DEFAULTS.model,
		},
		variant: flags.variant || DEFAULTS.variant,
		parts: [{ type: "text", text }],
	};
}

// --- SSE streaming ---

async function streamUntilIdle(sessionID, dir) {
	const headers = { Accept: "text/event-stream" };
	if (dir) headers["x-opencode-directory"] = dir;

	const res = await fetch(`${BASE_URL}/event`, { headers });
	if (!res.ok) throw new Error(`SSE connect failed: ${res.status}`);

	const reader = res.body.getReader();
	const decoder = new TextDecoder();
	let buffer = "";

	// Track parent + child session IDs
	const trackedSessions = new Set([sessionID]);

	try {
		while (true) {
			const { done, value } = await reader.read();
			if (done) break;

			buffer += decoder.decode(value, { stream: true });

			// SSE format: "data: <json>\n\n" (no event: field)
			const frames = buffer.split("\n\n");
			buffer = frames.pop();

			for (const frame of frames) {
				const trimmed = frame.trim();
				if (!trimmed) continue;

				let dataStr = "";
				for (const line of trimmed.split("\n")) {
					if (line.startsWith("data: ")) {
						dataStr = line.slice(6);
					}
				}

				if (!dataStr) continue;

				let data;
				try {
					data = JSON.parse(dataStr);
				} catch {
					continue;
				}

				const type = data.type;
				const props = data.properties || {};

				// Track child sessions (subtask spawns)
				if (type === "session.created" || type === "session.updated") {
					const info = props.info || props;
					if (info?.id && info?.parentID && trackedSessions.has(info.parentID)) {
						trackedSessions.add(info.id);
					}
				}

				// Filter: only events from tracked sessions
				const evtSession =
					props.sessionID ||
					props.part?.sessionID ||
					props.info?.id;

				if (evtSession && !trackedSessions.has(evtSession)) continue;

				// Stream clean readable text to stdout
				if (type === "message.part.delta" && props.field === "text" && props.delta) {
					process.stdout.write(props.delta);
				} else if (type === "message.part.updated") {
					const part = props.part;
					if (part?.type === "tool" && part.state === "running") {
						process.stdout.write(`\n> ${part.tool}\n`);
					} else if (part?.type === "subtask") {
						process.stdout.write(`\n>> subtask: ${part.agent || "agent"} — ${part.description || part.prompt || ""}\n`);
					}
				} else if (type === "message.updated") {
					if (props.info?.role === "assistant" && props.info?.time?.completed) {
						// Only exit when the ROOT session's assistant completes
						if (props.info.sessionID === sessionID) {
							process.stdout.write("\n");
							return;
						}
					}
				} else if (type === "session.idle") {
					// Only exit when ROOT session goes idle
					if (props.sessionID === sessionID) {
						process.stdout.write("\n");
						return;
					}
				}
			}
		}
	} finally {
		reader.cancel().catch(() => {});
	}
}

async function fetchFinalResult(sessionID, dir) {
	const messages = await api("GET", `/session/${sessionID}/message?limit=5`, null, dir);
	const arr = Array.isArray(messages) ? messages : [messages];

	// Find last assistant message
	const assistant = arr.reverse().find((m) => m.info?.role === "assistant");
	if (!assistant) return "";

	return (assistant.parts || [])
		.filter((p) => p.type === "text")
		.map((p) => p.text)
		.join("");
}

// --- Commands ---

async function status() {
	const data = await api("GET", "/global/health");
	console.log(JSON.stringify(data));
}

async function ask(flags, positional) {
	const text = positional.join(" ");
	if (!text) {
		console.error("Error: prompt text required");
		process.exit(1);
	}

	const dir = flags.dir || process.cwd();

	// Create session
	const session = await api("POST", "/session", {}, dir);

	// Connect SSE BEFORE firing prompt (avoid race)
	const streamPromise = streamUntilIdle(session.id, dir);

	// Fire async prompt
	await api("POST", `/session/${session.id}/prompt_async`, buildPromptBody(text, flags), dir);

	// Wait for stream to complete
	await streamPromise;

	// Fetch final result
	const result = await fetchFinalResult(session.id, dir);

	console.log(`\n___RESULT___\n${JSON.stringify({ sessionID: session.id, result })}`);
}

async function prompt(flags, positional) {
	const sessionID = flags.session;
	if (!sessionID) {
		console.error("Error: --session required");
		process.exit(1);
	}

	const text = positional.join(" ");
	if (!text) {
		console.error("Error: prompt text required");
		process.exit(1);
	}

	const dir = flags.dir || process.cwd();

	// Connect SSE BEFORE firing prompt
	const streamPromise = streamUntilIdle(sessionID, dir);

	// Fire async prompt
	await api("POST", `/session/${sessionID}/prompt_async`, buildPromptBody(text, flags), dir);

	// Wait for stream to complete
	await streamPromise;

	// Fetch final result
	const result = await fetchFinalResult(sessionID, dir);

	console.log(`\n___RESULT___\n${JSON.stringify({ result })}`);
}

// --- Main ---

async function main() {
	const { command, flags, positional } = parseArgs(process.argv);

	switch (command) {
		case "status":
			return status();
		case "ask":
			return ask(flags, positional);
		case "prompt":
			return prompt(flags, positional);
		default:
			console.error(`Usage: node opencode-cli.js <command> [flags] [text]

Commands:
  status                       Check server health
  ask [flags] "prompt"         One-shot: create session + prompt + stream + result
  prompt --session <id> "text" Follow-up on existing session

Flags:
  --dir <path>       Working directory (default: cwd)
  --agent <type>     Agent type (default: plan)
  --provider <id>    Provider (default: openai)
  --model <id>       Model (default: gpt-5.4)
  --variant <level>  Variant (default: high)
  --session <id>     Session ID (prompt command only)`);
			process.exit(1);
	}
}

main().catch((err) => {
	console.error(`Error: ${err.message}`);
	process.exit(1);
});
