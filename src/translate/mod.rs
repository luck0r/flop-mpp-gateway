use std::collections::BTreeMap;

use serde_json::{json, Map, Value};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum TranslationError {
    #[error("invalid JSON request: {0}")]
    InvalidJson(String),
    #[error("unsupported request feature: {0}")]
    Unsupported(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiDialect {
    ChatCompletions,
    Responses,
    AnthropicMessages,
}

#[derive(Debug, Clone)]
pub struct AdmittedRequest {
    pub model: String,
    pub requested_max_output: Option<u32>,
    pub stream: bool,
    pub is_preconnect_probe: bool,
    pub body: Value,
}

pub fn canonical_model_name(raw: &str) -> &str {
    let trimmed = raw.trim();
    trimmed
        .strip_prefix("tempo/flop/")
        .or_else(|| trimmed.strip_prefix("flop/"))
        .unwrap_or(trimmed)
}

/// Validates and admits inbound requests BEFORE issuing an HTTP 402 challenge so users never
/// pay on-chain for malformed or unsupported requests.
pub fn admit_request(dialect: ApiDialect, raw_body: &[u8]) -> Result<AdmittedRequest, TranslationError> {
    let body: Value =
        serde_json::from_slice(raw_body).map_err(|e| TranslationError::InvalidJson(e.to_string()))?;
    let obj = body
        .as_object()
        .ok_or_else(|| TranslationError::InvalidJson("request body must be a JSON object".into()))?;

    let raw_model = obj
        .get("model")
        .and_then(Value::as_str)
        .map(canonical_model_name)
        .filter(|m| !m.is_empty() && m.len() <= 256 && !m.bytes().any(|b| b.is_ascii_control()))
        .ok_or_else(|| TranslationError::InvalidJson("missing or invalid 'model'".into()))?
        .to_owned();

    let stream = obj.get("stream").and_then(Value::as_bool).unwrap_or(false);

    match dialect {
        ApiDialect::ChatCompletions => {
            if let Some(n) = obj.get("n").and_then(Value::as_u64) {
                if n != 1 {
                    return Err(TranslationError::Unsupported("n != 1 is not supported in v1".into()));
                }
            }
            let is_probe = obj.get("messages").is_none() && obj.len() == 1;
            if !is_probe && !obj.get("messages").is_some_and(Value::is_array) {
                return Err(TranslationError::InvalidJson("missing 'messages' array".into()));
            }
            let requested_max = obj
                .get("max_completion_tokens")
                .or_else(|| obj.get("max_tokens"))
                .and_then(Value::as_u64)
                .map(|v| v.min(u32::MAX as u64) as u32);
            Ok(AdmittedRequest {
                model: raw_model,
                requested_max_output: requested_max,
                stream,
                is_preconnect_probe: is_probe,
                body,
            })
        }
        ApiDialect::Responses => {
            if obj.get("store").and_then(Value::as_bool) == Some(true) {
                return Err(TranslationError::Unsupported(
                    "store: true is not supported on stateless FLOP MPP gateway".into(),
                ));
            }
            if obj.get("previous_response_id").is_some_and(|v| !v.is_null()) {
                return Err(TranslationError::Unsupported(
                    "previous_response_id is not supported on stateless FLOP MPP gateway".into(),
                ));
            }
            if obj.get("background").and_then(Value::as_bool) == Some(true) {
                return Err(TranslationError::Unsupported(
                    "background: true is not supported".into(),
                ));
            }
            // Handle nanocode's `Mpp::preconnect` minimal `{"model":"<id>"}` probe cleanly.
            let is_probe = obj.get("input").is_none() && obj.len() == 1;
            if !is_probe {
                match obj.get("input") {
                    Some(Value::String(_)) | Some(Value::Array(_)) => {}
                    _ => {
                        return Err(TranslationError::InvalidJson(
                            "'input' must be a string or array of items".into(),
                        ));
                    }
                }
            }
            let requested_max = obj
                .get("max_output_tokens")
                .and_then(Value::as_u64)
                .map(|v| v.min(u32::MAX as u64) as u32);
            Ok(AdmittedRequest {
                model: raw_model,
                requested_max_output: requested_max,
                stream,
                is_preconnect_probe: is_probe,
                body,
            })
        }
        ApiDialect::AnthropicMessages => {
            let is_probe = obj.get("messages").is_none() && obj.len() == 1;
            if !is_probe && !obj.get("messages").is_some_and(Value::is_array) {
                return Err(TranslationError::InvalidJson("missing 'messages' array".into()));
            }
            let requested_max = obj
                .get("max_tokens")
                .and_then(Value::as_u64)
                .map(|v| v.min(u32::MAX as u64) as u32);
            Ok(AdmittedRequest {
                model: raw_model,
                requested_max_output: requested_max,
                stream,
                is_preconnect_probe: is_probe,
                body,
            })
        }
    }
}

/// Validates and translates the full inbound request into the upstream FLOP Chat Completions
/// payload BEFORE issuing a 402 challenge or settling payment.
pub fn build_upstream_chat_request(
    dialect: ApiDialect,
    admitted: &AdmittedRequest,
    clamped_max_tokens: u32,
) -> Result<Value, TranslationError> {
    match dialect {
        ApiDialect::ChatCompletions => {
            normalize_chat_request_with_cap(&admitted.body, &admitted.model, clamped_max_tokens)
        }
        ApiDialect::Responses => {
            responses_to_chat_request(&admitted.body, &admitted.model, clamped_max_tokens)
        }
        ApiDialect::AnthropicMessages => {
            messages_to_chat_request(&admitted.body, &admitted.model, clamped_max_tokens)
        }
    }
}

pub fn normalize_chat_request_with_cap(
    body: &Value,
    canonical_model: &str,
    clamped_max_tokens: u32,
) -> Result<Value, TranslationError> {
    let mut obj = body
        .as_object()
        .cloned()
        .ok_or_else(|| TranslationError::InvalidJson("request must be an object".into()))?;
    obj.insert("model".into(), json!(canonical_model));
    obj.insert("max_tokens".into(), json!(clamped_max_tokens));
    obj.remove("max_completion_tokens");
    let messages = obj
        .get_mut("messages")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| TranslationError::InvalidJson("missing 'messages' array".into()))?;
    if messages.is_empty() {
        return Err(TranslationError::InvalidJson(
            "'messages' array must not be empty".into(),
        ));
    }
    for msg in messages.iter_mut() {
        let m = msg
            .as_object_mut()
            .ok_or_else(|| TranslationError::InvalidJson("each message must be a JSON object".into()))?;
        let role = m
            .get("role")
            .and_then(Value::as_str)
            .filter(|r| matches!(*r, "system" | "developer" | "user" | "assistant" | "tool"))
            .ok_or_else(|| {
                TranslationError::InvalidJson("message missing valid 'role'".into())
            })?
            .to_owned();
        if role == "developer" {
            m.insert("role".into(), json!("system"));
        }
        match m.get("content") {
            Some(Value::String(_)) => {}
            Some(Value::Null) | None => {
                if role != "assistant" || !m.get("tool_calls").is_some_and(Value::is_array) {
                    return Err(TranslationError::InvalidJson(
                        "message missing 'content'".into(),
                    ));
                }
            }
            Some(Value::Array(parts)) => {
                for part in parts {
                    let part_obj = part.as_object().ok_or_else(|| {
                        TranslationError::InvalidJson("content part must be a JSON object".into())
                    })?;
                    let ptype = part_obj
                        .get("type")
                        .and_then(Value::as_str)
                        .ok_or_else(|| {
                            TranslationError::InvalidJson("content part missing string 'type'".into())
                        })?;
                    if ptype != "text" {
                        return Err(TranslationError::Unsupported(format!(
                            "non-text content part '{ptype}' is not supported in v1"
                        )));
                    }
                    if !part_obj.get("text").is_some_and(Value::is_string) {
                        return Err(TranslationError::InvalidJson(
                            "text content part requires a string 'text' field".into(),
                        ));
                    }
                }
            }
            _ => {
                return Err(TranslationError::InvalidJson(
                    "message 'content' must be a string or content-part array".into(),
                ));
            }
        }
    }
    if obj.get("stream").and_then(Value::as_bool) == Some(true) {
        obj.insert("stream_options".into(), json!({ "include_usage": true }));
    }
    Ok(Value::Object(obj))
}

fn translate_responses_tool_choice(tc: &Value) -> Result<Value, TranslationError> {
    match tc {
        Value::String(s) if matches!(s.as_str(), "auto" | "none" | "required") => Ok(json!(s)),
        Value::Object(obj) => {
            let kind = obj.get("type").and_then(Value::as_str).unwrap_or("");
            if kind == "function" {
                let name = obj
                    .get("name")
                    .or_else(|| obj.get("function").and_then(|f| f.get("name")))
                    .and_then(Value::as_str)
                    .filter(|n| !n.is_empty())
                    .ok_or_else(|| {
                        TranslationError::InvalidJson("function tool_choice requires 'name'".into())
                    })?;
                Ok(json!({ "type": "function", "function": { "name": name } }))
            } else {
                Err(TranslationError::Unsupported(format!(
                    "unsupported Responses tool_choice type '{kind}'"
                )))
            }
        }
        _ => Err(TranslationError::Unsupported(
            "unsupported Responses tool_choice".into(),
        )),
    }
}

fn translate_messages_tool_choice(tc: &Value) -> Result<Value, TranslationError> {
    let obj = tc
        .as_object()
        .ok_or_else(|| TranslationError::InvalidJson("Messages tool_choice must be an object".into()))?;
    let kind = obj.get("type").and_then(Value::as_str).unwrap_or("");
    match kind {
        "auto" => Ok(json!("auto")),
        "any" => Ok(json!("required")),
        "none" => Ok(json!("none")),
        "tool" => {
            let name = obj
                .get("name")
                .and_then(Value::as_str)
                .filter(|n| !n.is_empty())
                .ok_or_else(|| {
                    TranslationError::InvalidJson("Messages tool_choice type 'tool' requires 'name'".into())
                })?;
            Ok(json!({ "type": "function", "function": { "name": name } }))
        }
        other => Err(TranslationError::Unsupported(format!(
            "unsupported Messages tool_choice type '{other}'"
        ))),
    }
}

fn flatten_text_content_strict(content: Option<&Value>) -> Result<String, TranslationError> {
    match content {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(s)) => Ok(s.clone()),
        Some(Value::Array(parts)) => {
            let mut buf = String::new();
            for part in parts {
                let part_obj = part.as_object().ok_or_else(|| {
                    TranslationError::InvalidJson("content part must be a JSON object".into())
                })?;
                let ptype = part_obj.get("type").and_then(Value::as_str).unwrap_or("");
                if !matches!(ptype, "text" | "input_text" | "output_text") {
                    return Err(TranslationError::Unsupported(format!(
                        "non-text content part '{ptype}' is not supported in v1"
                    )));
                }
                let text = part_obj
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        TranslationError::InvalidJson(
                            "text content part requires a string 'text' field".into(),
                        )
                    })?;
                if !buf.is_empty() {
                    buf.push('\n');
                }
                buf.push_str(text);
            }
            Ok(buf)
        }
        _ => Err(TranslationError::InvalidJson(
            "message content must be a string or content-part array".into(),
        )),
    }
}

/// Translates an OpenAI Responses API request (`/v1/responses`) into a FLOP-compatible
/// OpenAI Chat Completions request (`/v1/chat/completions`).
pub fn responses_to_chat_request(
    body: &Value,
    canonical_model: &str,
    clamped_max_tokens: u32,
) -> Result<Value, TranslationError> {
    let obj = body
        .as_object()
        .ok_or_else(|| TranslationError::InvalidJson("request must be an object".into()))?;

    let mut messages: Vec<Value> = Vec::new();
    if let Some(instructions) = obj.get("instructions").and_then(Value::as_str) {
        if !instructions.trim().is_empty() {
            messages.push(json!({ "role": "system", "content": instructions }));
        }
    }

    match obj.get("input") {
        Some(Value::String(text)) => {
            messages.push(json!({ "role": "user", "content": text }));
        }
        Some(Value::Array(items)) => {
            let mut pending_tool_calls: Vec<Value> = Vec::new();
            let flush_tool_calls = |msgs: &mut Vec<Value>, calls: &mut Vec<Value>| {
                if !calls.is_empty() {
                    let taken = std::mem::take(calls);
                    msgs.push(json!({
                        "role": "assistant",
                        "content": Value::Null,
                        "tool_calls": taken,
                    }));
                }
            };

            for item in items {
                let item_obj = item.as_object().ok_or_else(|| {
                    TranslationError::InvalidJson("input array items must be JSON objects".into())
                })?;
                let item_type = item_obj.get("type").and_then(Value::as_str).unwrap_or("message");
                match item_type {
                    "function_call" => {
                        let call_id = item_obj
                            .get("call_id")
                            .or_else(|| item_obj.get("id"))
                            .and_then(Value::as_str)
                            .unwrap_or("call_0");
                        let name = item_obj.get("name").and_then(Value::as_str).unwrap_or("tool");
                        let args = item_obj
                            .get("arguments")
                            .and_then(Value::as_str)
                            .unwrap_or("{}");
                        pending_tool_calls.push(json!({
                            "id": call_id,
                            "type": "function",
                            "function": {
                                "name": name,
                                "arguments": args,
                            }
                        }));
                    }
                    "function_call_output" => {
                        flush_tool_calls(&mut messages, &mut pending_tool_calls);
                        let call_id = item_obj
                            .get("call_id")
                            .and_then(Value::as_str)
                            .unwrap_or("call_0");
                        let output = match item_obj.get("output") {
                            Some(Value::String(s)) => s.clone(),
                            Some(other) => other.to_string(),
                            None => String::new(),
                        };
                        messages.push(json!({
                            "role": "tool",
                            "tool_call_id": call_id,
                            "content": output,
                        }));
                    }
                    "message" => {
                        flush_tool_calls(&mut messages, &mut pending_tool_calls);
                        let raw_role = item_obj.get("role").and_then(Value::as_str).unwrap_or("user");
                        let role = if raw_role == "developer" { "system" } else { raw_role };
                        let content = flatten_text_content_strict(item_obj.get("content"))?;
                        messages.push(json!({ "role": role, "content": content }));
                    }
                    other => {
                        return Err(TranslationError::Unsupported(format!(
                            "unsupported Responses input item type '{other}'"
                        )));
                    }
                }
            }
            flush_tool_calls(&mut messages, &mut pending_tool_calls);
        }
        _ => {
            return Err(TranslationError::InvalidJson(
                "'input' must be a string or array of items".into(),
            ));
        }
    }

    let mut out = Map::new();
    out.insert("model".into(), json!(canonical_model));
    out.insert("messages".into(), Value::Array(messages));
    out.insert("max_tokens".into(), json!(clamped_max_tokens));

    let stream = obj.get("stream").and_then(Value::as_bool).unwrap_or(false);
    out.insert("stream".into(), json!(stream));
    if stream {
        out.insert("stream_options".into(), json!({ "include_usage": true }));
    }
    if let Some(temp) = obj.get("temperature") {
        out.insert("temperature".into(), temp.clone());
    }
    if let Some(top_p) = obj.get("top_p") {
        out.insert("top_p".into(), top_p.clone());
    }
    if let Some(tools) = obj.get("tools").and_then(Value::as_array) {
        let mut chat_tools = Vec::new();
        for tool in tools {
            let t = tool
                .as_object()
                .ok_or_else(|| TranslationError::InvalidJson("tool entry must be an object".into()))?;
            let ttype = t.get("type").and_then(Value::as_str).unwrap_or("");
            if ttype != "function" {
                return Err(TranslationError::Unsupported(format!(
                    "unsupported Responses tool type '{ttype}'"
                )));
            }
            let name = t
                .get("name")
                .and_then(Value::as_str)
                .filter(|n| !n.is_empty())
                .ok_or_else(|| TranslationError::InvalidJson("function tool missing 'name'".into()))?;
            let mut func = Map::new();
            func.insert("name".into(), json!(name));
            if let Some(desc) = t.get("description") {
                func.insert("description".into(), desc.clone());
            }
            if let Some(params) = t.get("parameters") {
                func.insert("parameters".into(), params.clone());
            }
            chat_tools.push(json!({
                "type": "function",
                "function": Value::Object(func),
            }));
        }
        if !chat_tools.is_empty() {
            out.insert("tools".into(), Value::Array(chat_tools));
        }
    }
    if let Some(tc) = obj.get("tool_choice").filter(|v| !v.is_null()) {
        out.insert("tool_choice".into(), translate_responses_tool_choice(tc)?);
    }

    Ok(Value::Object(out))
}

pub fn chat_to_responses_json(chat: &Value, model_fallback: &str) -> Value {
    let resp_id = format!("resp_{}", Uuid::new_v4().simple());
    let model = chat
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or(model_fallback);
    let choice = chat.get("choices").and_then(Value::as_array).and_then(|c| c.first());
    let finish_reason = choice
        .and_then(|c| c.get("finish_reason"))
        .and_then(Value::as_str)
        .unwrap_or("stop");
    let message = choice.and_then(|c| c.get("message"));

    let mut output: Vec<Value> = Vec::new();
    if let Some(text) = message.and_then(|m| m.get("content")).and_then(Value::as_str) {
        if !text.is_empty() {
            output.push(json!({
                "id": format!("msg_{}", Uuid::new_v4().simple()),
                "type": "message",
                "status": "completed",
                "role": "assistant",
                "content": [{
                    "type": "output_text",
                    "text": text,
                    "annotations": [],
                }]
            }));
        }
    }
    if let Some(calls) = message
        .and_then(|m| m.get("tool_calls"))
        .and_then(Value::as_array)
    {
        for call in calls {
            let call_id = call.get("id").and_then(Value::as_str).unwrap_or("call_0");
            let name = call
                .get("function")
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("tool");
            let arguments = call
                .get("function")
                .and_then(|f| f.get("arguments"))
                .and_then(Value::as_str)
                .unwrap_or("{}");
            output.push(json!({
                "id": format!("fc_{}", Uuid::new_v4().simple()),
                "type": "function_call",
                "status": "completed",
                "call_id": call_id,
                "name": name,
                "arguments": arguments,
            }));
        }
    }

    let prompt_tokens = chat
        .get("usage")
        .and_then(|u| u.get("prompt_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let completion_tokens = chat
        .get("usage")
        .and_then(|u| u.get("completion_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let total_tokens = chat
        .get("usage")
        .and_then(|u| u.get("total_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(prompt_tokens + completion_tokens);

    let (status, incomplete_details) = if finish_reason == "length" {
        ("incomplete", json!({ "reason": "max_output_tokens" }))
    } else {
        ("completed", Value::Null)
    };

    json!({
        "id": resp_id,
        "object": "response",
        "status": status,
        "incomplete_details": incomplete_details,
        "model": model,
        "output": output,
        "usage": {
            "input_tokens": prompt_tokens,
            "output_tokens": completion_tokens,
            "total_tokens": total_tokens,
        }
    })
}

/// Translates Anthropic `/v1/messages` request into OpenAI `/v1/chat/completions`,
/// preserving sampling parameters (`temperature`, `top_p`, `stop_sequences` -> `stop`) and
/// `tool_choice`, and rejecting unsupported non-text blocks pre-402.
pub fn messages_to_chat_request(
    body: &Value,
    canonical_model: &str,
    clamped_max_tokens: u32,
) -> Result<Value, TranslationError> {
    let obj = body
        .as_object()
        .ok_or_else(|| TranslationError::InvalidJson("request must be an object".into()))?;

    let mut messages: Vec<Value> = Vec::new();
    if let Some(sys) = obj.get("system") {
        let sys_text = flatten_text_content_strict(Some(sys))?;
        if !sys_text.is_empty() {
            messages.push(json!({ "role": "system", "content": sys_text }));
        }
    }

    let src_msgs = obj
        .get("messages")
        .and_then(Value::as_array)
        .ok_or_else(|| TranslationError::InvalidJson("missing 'messages' array".into()))?;
    for msg in src_msgs {
        let m = msg
            .as_object()
            .ok_or_else(|| TranslationError::InvalidJson("message entry must be an object".into()))?;
        let role = m.get("role").and_then(Value::as_str).unwrap_or("user");
        match m.get("content") {
            Some(Value::String(s)) => {
                messages.push(json!({ "role": role, "content": s }));
            }
            Some(Value::Array(blocks)) => {
                let mut text_buf = String::new();
                let mut tool_calls = Vec::new();
                for b in blocks {
                    let btype = b.get("type").and_then(Value::as_str).unwrap_or("");
                    match btype {
                        "text" => {
                            if let Some(t) = b.get("text").and_then(Value::as_str) {
                                if !text_buf.is_empty() {
                                    text_buf.push('\n');
                                }
                                text_buf.push_str(t);
                            }
                        }
                        "tool_use" => {
                            let id = b.get("id").and_then(Value::as_str).unwrap_or("toolu_0");
                            let name = b.get("name").and_then(Value::as_str).unwrap_or("tool");
                            let args = b
                                .get("input")
                                .map(|v| v.to_string())
                                .unwrap_or_else(|| "{}".to_owned());
                            tool_calls.push(json!({
                                "id": id,
                                "type": "function",
                                "function": { "name": name, "arguments": args }
                            }));
                        }
                        "tool_result" => {
                            let id = b
                                .get("tool_use_id")
                                .and_then(Value::as_str)
                                .unwrap_or("toolu_0");
                            let content = flatten_text_content_strict(b.get("content"))?;
                            messages.push(json!({
                                "role": "tool",
                                "tool_call_id": id,
                                "content": content,
                            }));
                        }
                        other => {
                            return Err(TranslationError::Unsupported(format!(
                                "unsupported Messages content block type '{other}'"
                            )));
                        }
                    }
                }
                if !tool_calls.is_empty() {
                    messages.push(json!({
                        "role": "assistant",
                        "content": if text_buf.is_empty() { Value::Null } else { json!(text_buf) },
                        "tool_calls": tool_calls,
                    }));
                } else if !text_buf.is_empty() {
                    messages.push(json!({ "role": role, "content": text_buf }));
                }
            }
            _ => {
                return Err(TranslationError::InvalidJson(
                    "message content must be a string or block array".into(),
                ));
            }
        }
    }

    let mut out = Map::new();
    out.insert("model".into(), json!(canonical_model));
    out.insert("messages".into(), Value::Array(messages));
    out.insert("max_tokens".into(), json!(clamped_max_tokens));
    let stream = obj.get("stream").and_then(Value::as_bool).unwrap_or(false);
    out.insert("stream".into(), json!(stream));
    if stream {
        out.insert("stream_options".into(), json!({ "include_usage": true }));
    }
    if let Some(temp) = obj.get("temperature") {
        out.insert("temperature".into(), temp.clone());
    }
    if let Some(top_p) = obj.get("top_p") {
        out.insert("top_p".into(), top_p.clone());
    }
    if let Some(stops) = obj.get("stop_sequences") {
        out.insert("stop".into(), stops.clone());
    }
    if let Some(tools) = obj.get("tools").and_then(Value::as_array) {
        let mut chat_tools = Vec::new();
        for t in tools {
            let name = t
                .get("name")
                .and_then(Value::as_str)
                .filter(|n| !n.is_empty())
                .ok_or_else(|| TranslationError::InvalidJson("tool missing 'name'".into()))?;
            let mut func = Map::new();
            func.insert("name".into(), json!(name));
            if let Some(desc) = t.get("description") {
                func.insert("description".into(), desc.clone());
            }
            if let Some(schema) = t.get("input_schema") {
                func.insert("parameters".into(), schema.clone());
            }
            chat_tools.push(json!({ "type": "function", "function": Value::Object(func) }));
        }
        if !chat_tools.is_empty() {
            out.insert("tools".into(), Value::Array(chat_tools));
        }
    }
    if let Some(tc) = obj.get("tool_choice").filter(|v| !v.is_null()) {
        out.insert("tool_choice".into(), translate_messages_tool_choice(tc)?);
    }
    Ok(Value::Object(out))
}

pub fn chat_to_messages_json(chat: &Value, model_fallback: &str) -> Value {
    let msg_id = format!("msg_{}", Uuid::new_v4().simple());
    let model = chat
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or(model_fallback);
    let choice = chat.get("choices").and_then(Value::as_array).and_then(|c| c.first());
    let finish_reason = choice
        .and_then(|c| c.get("finish_reason"))
        .and_then(Value::as_str)
        .unwrap_or("stop");
    let message = choice.and_then(|c| c.get("message"));

    let mut content: Vec<Value> = Vec::new();
    if let Some(text) = message.and_then(|m| m.get("content")).and_then(Value::as_str) {
        if !text.is_empty() {
            content.push(json!({ "type": "text", "text": text }));
        }
    }
    if let Some(calls) = message
        .and_then(|m| m.get("tool_calls"))
        .and_then(Value::as_array)
    {
        for call in calls {
            let id = call.get("id").and_then(Value::as_str).unwrap_or("toolu_0");
            let name = call
                .get("function")
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("tool");
            let args_str = call
                .get("function")
                .and_then(|f| f.get("arguments"))
                .and_then(Value::as_str)
                .unwrap_or("{}");
            let input: Value = serde_json::from_str(args_str).unwrap_or_else(|_| json!({}));
            content.push(json!({
                "type": "tool_use",
                "id": id,
                "name": name,
                "input": input,
            }));
        }
    }

    let stop_reason = match finish_reason {
        "tool_calls" => "tool_use",
        "length" => "max_tokens",
        _ => "end_turn",
    };
    let in_tok = chat
        .get("usage")
        .and_then(|u| u.get("prompt_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let out_tok = chat
        .get("usage")
        .and_then(|u| u.get("completion_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);

    json!({
        "id": msg_id,
        "type": "message",
        "role": "assistant",
        "model": model,
        "content": content,
        "stop_reason": stop_reason,
        "stop_sequence": Value::Null,
        "usage": {
            "input_tokens": in_tok,
            "output_tokens": out_tok,
        }
    })
}

/// Stateful SSE transducer: converts OpenAI Chat Completions `data: {...}` chunks
/// into strict OpenAI Responses API SSE events.
pub struct ResponsesSseTranslator {
    resp_id: String,
    model: String,
    msg_id: String,
    started: bool,
    text_output_index: Option<usize>,
    text_buf: String,
    next_output_index: usize,
    tool_calls: BTreeMap<usize, ToolAcc>,
    seq: u64,
    input_tokens: u64,
    output_tokens: u64,
    finish_reason: Option<String>,
    saw_done: bool,
    finished: bool,
}

struct ToolAcc {
    item_id: String,
    call_id: String,
    name: String,
    args: String,
    output_index: usize,
}

impl ResponsesSseTranslator {
    pub fn new(model: String) -> Self {
        Self {
            resp_id: format!("resp_{}", Uuid::new_v4().simple()),
            model,
            msg_id: format!("msg_{}", Uuid::new_v4().simple()),
            started: false,
            text_output_index: None,
            text_buf: String::new(),
            next_output_index: 0,
            tool_calls: BTreeMap::new(),
            seq: 0,
            input_tokens: 0,
            output_tokens: 0,
            finish_reason: None,
            saw_done: false,
            finished: false,
        }
    }

    pub fn is_protocol_complete(&self) -> bool {
        self.saw_done || self.finish_reason.is_some()
    }

    pub fn is_finished(&self) -> bool {
        self.finished
    }

    fn emit(&mut self, event: &str, mut payload: Value) -> String {
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("type".into(), json!(event));
            obj.insert("sequence_number".into(), json!(self.seq));
        }
        self.seq += 1;
        format!("event: {event}\ndata: {payload}\n\n")
    }

    pub fn emit_failed(&mut self, message: &str) -> String {
        self.finished = true;
        self.emit(
            "response.failed",
            json!({
                "response": {
                    "id": self.resp_id,
                    "object": "response",
                    "status": "failed",
                    "model": self.model,
                    "error": {
                        "code": "upstream_stream_interrupted",
                        "message": message,
                    }
                }
            }),
        )
    }

    pub fn push_chat_data_line(&mut self, data: &str) -> Vec<String> {
        let mut out = Vec::new();
        if !self.started {
            self.started = true;
            let base = json!({
                "id": self.resp_id,
                "object": "response",
                "status": "in_progress",
                "model": self.model,
                "output": [],
            });
            out.push(self.emit("response.created", json!({ "response": base.clone() })));
            out.push(self.emit("response.in_progress", json!({ "response": base })));
        }

        let trimmed = data.trim();
        if trimmed == "[DONE]" {
            self.saw_done = true;
            out.extend(self.finish());
            return out;
        }
        let Ok(chunk) = serde_json::from_str::<Value>(trimmed) else {
            return out;
        };
        if let Some(usage) = chunk.get("usage") {
            if let Some(i) = usage.get("prompt_tokens").and_then(Value::as_u64) {
                self.input_tokens = i;
            }
            if let Some(o) = usage.get("completion_tokens").and_then(Value::as_u64) {
                self.output_tokens = o;
            }
        }
        let Some(choice) = chunk
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|c| c.first())
        else {
            return out;
        };
        if let Some(fr) = choice.get("finish_reason").and_then(Value::as_str) {
            self.finish_reason = Some(fr.to_owned());
        }
        let Some(delta) = choice.get("delta") else {
            return out;
        };
        if let Some(text) = delta.get("content").and_then(Value::as_str) {
            if !text.is_empty() {
                let output_index = match self.text_output_index {
                    Some(idx) => idx,
                    None => {
                        let idx = self.next_output_index;
                        self.next_output_index += 1;
                        self.text_output_index = Some(idx);
                        out.push(self.emit(
                            "response.output_item.added",
                            json!({
                                "output_index": idx,
                                "item": {
                                    "id": self.msg_id,
                                    "type": "message",
                                    "status": "in_progress",
                                    "role": "assistant",
                                    "content": [],
                                }
                            }),
                        ));
                        out.push(self.emit(
                            "response.content_part.added",
                            json!({
                                "item_id": self.msg_id,
                                "output_index": idx,
                                "content_index": 0,
                                "part": { "type": "output_text", "text": "", "annotations": [] }
                            }),
                        ));
                        idx
                    }
                };
                self.text_buf.push_str(text);
                out.push(self.emit(
                    "response.output_text.delta",
                    json!({
                        "item_id": self.msg_id,
                        "output_index": output_index,
                        "content_index": 0,
                        "delta": text,
                    }),
                ));
            }
        }
        if let Some(tcs) = delta.get("tool_calls").and_then(Value::as_array) {
            for tc in tcs {
                let idx = tc.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                let is_new = !self.tool_calls.contains_key(&idx);
                if is_new {
                    let output_index = self.next_output_index;
                    self.next_output_index += 1;
                    let call_id = tc
                        .get("id")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                        .unwrap_or_else(|| format!("call_{idx}"));
                    let name = tc
                        .get("function")
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    let item_id = format!("fc_{}", Uuid::new_v4().simple());
                    self.tool_calls.insert(
                        idx,
                        ToolAcc {
                            item_id: item_id.clone(),
                            call_id: call_id.clone(),
                            name: name.clone(),
                            args: String::new(),
                            output_index,
                        },
                    );
                    out.push(self.emit(
                        "response.output_item.added",
                        json!({
                            "output_index": output_index,
                            "item": {
                                "id": item_id,
                                "type": "function_call",
                                "status": "in_progress",
                                "call_id": call_id,
                                "name": name,
                                "arguments": "",
                            }
                        }),
                    ));
                }
                if let Some(arg_delta) = tc
                    .get("function")
                    .and_then(|f| f.get("arguments"))
                    .and_then(Value::as_str)
                {
                    if !arg_delta.is_empty() {
                        if let Some(acc) = self.tool_calls.get_mut(&idx) {
                            acc.args.push_str(arg_delta);
                            let item_id = acc.item_id.clone();
                            let output_index = acc.output_index;
                            out.push(self.emit(
                                "response.function_call_arguments.delta",
                                json!({
                                    "item_id": item_id,
                                    "output_index": output_index,
                                    "delta": arg_delta,
                                }),
                            ));
                        }
                    }
                }
            }
        }
        out
    }

    pub fn finish(&mut self) -> Vec<String> {
        if self.finished {
            return Vec::new();
        }
        self.finished = true;
        let mut out = Vec::new();
        let mut ordered_items: BTreeMap<usize, Value> = BTreeMap::new();

        if let Some(text_idx) = self.text_output_index {
            let text = self.text_buf.clone();
            let msg_id = self.msg_id.clone();
            out.push(self.emit(
                "response.output_text.done",
                json!({
                    "item_id": msg_id,
                    "output_index": text_idx,
                    "content_index": 0,
                    "text": text,
                }),
            ));
            out.push(self.emit(
                "response.content_part.done",
                json!({
                    "item_id": msg_id,
                    "output_index": text_idx,
                    "content_index": 0,
                    "part": { "type": "output_text", "text": text, "annotations": [] }
                }),
            ));
            let msg_item = json!({
                "id": msg_id,
                "type": "message",
                "status": "completed",
                "role": "assistant",
                "content": [{ "type": "output_text", "text": text, "annotations": [] }]
            });
            out.push(self.emit(
                "response.output_item.done",
                json!({ "output_index": text_idx, "item": msg_item.clone() }),
            ));
            ordered_items.insert(text_idx, msg_item);
        }

        let tools: Vec<(String, String, String, String, usize)> = self
            .tool_calls
            .values()
            .map(|a| {
                (
                    a.item_id.clone(),
                    a.call_id.clone(),
                    a.name.clone(),
                    a.args.clone(),
                    a.output_index,
                )
            })
            .collect();
        for (item_id, call_id, name, args, output_index) in tools {
            out.push(self.emit(
                "response.function_call_arguments.done",
                json!({
                    "item_id": item_id,
                    "output_index": output_index,
                    "arguments": args,
                }),
            ));
            let fc_item = json!({
                "id": item_id,
                "type": "function_call",
                "status": "completed",
                "call_id": call_id,
                "name": name,
                "arguments": args,
            });
            out.push(self.emit(
                "response.output_item.done",
                json!({ "output_index": output_index, "item": fc_item.clone() }),
            ));
            ordered_items.insert(output_index, fc_item);
        }

        let output_items: Vec<Value> = ordered_items.into_values().collect();
        let is_length = self.finish_reason.as_deref() == Some("length");
        let (event_name, status, incomplete_details) = if is_length {
            (
                "response.incomplete",
                "incomplete",
                json!({ "reason": "max_output_tokens" }),
            )
        } else {
            ("response.completed", "completed", Value::Null)
        };
        out.push(self.emit(
            event_name,
            json!({
                "response": {
                    "id": self.resp_id,
                    "object": "response",
                    "status": status,
                    "incomplete_details": incomplete_details,
                    "model": self.model,
                    "output": output_items,
                    "usage": {
                        "input_tokens": self.input_tokens,
                        "output_tokens": self.output_tokens,
                        "total_tokens": self.input_tokens + self.output_tokens,
                    }
                }
            }),
        ));
        out.push("data: [DONE]\n\n".to_owned());
        out
    }
}

/// Stateful SSE transducer: converts OpenAI Chat Completions chunks into Anthropic Messages SSE
/// events (`message_start`, `content_block_start`/`delta`/`stop` for both `text` and `tool_use`,
/// `message_delta` with stop_reason + usage, `message_stop`).
pub struct MessagesSseTranslator {
    msg_id: String,
    model: String,
    started: bool,
    text_block_index: Option<usize>,
    next_block_index: usize,
    tool_blocks: BTreeMap<usize, usize>,
    input_tokens: u64,
    output_tokens: u64,
    finish_reason: Option<String>,
    saw_done: bool,
    finished: bool,
}

impl MessagesSseTranslator {
    pub fn new(model: String) -> Self {
        Self {
            msg_id: format!("msg_{}", Uuid::new_v4().simple()),
            model,
            started: false,
            text_block_index: None,
            next_block_index: 0,
            tool_blocks: BTreeMap::new(),
            input_tokens: 0,
            output_tokens: 0,
            finish_reason: None,
            saw_done: false,
            finished: false,
        }
    }

    pub fn is_protocol_complete(&self) -> bool {
        self.saw_done || self.finish_reason.is_some()
    }

    pub fn is_finished(&self) -> bool {
        self.finished
    }

    pub fn emit_error(&mut self, message: &str) -> String {
        self.finished = true;
        format!(
            "event: error\ndata: {}\n\n",
            json!({
                "type": "error",
                "error": { "type": "api_error", "message": message }
            })
        )
    }

    fn ensure_started(&mut self, out: &mut Vec<String>) {
        if !self.started {
            self.started = true;
            out.push(format!(
                "event: message_start\ndata: {}\n\n",
                json!({
                    "type": "message_start",
                    "message": {
                        "id": self.msg_id,
                        "type": "message",
                        "role": "assistant",
                        "model": self.model,
                        "content": [],
                        "stop_reason": Value::Null,
                        "stop_sequence": Value::Null,
                        "usage": {
                            "input_tokens": self.input_tokens,
                            "output_tokens": 0,
                        }
                    }
                })
            ));
        }
    }

    pub fn push_chat_data_line(&mut self, data: &str) -> Vec<String> {
        let mut out = Vec::new();
        self.ensure_started(&mut out);

        let trimmed = data.trim();
        if trimmed == "[DONE]" {
            self.saw_done = true;
            out.extend(self.finish());
            return out;
        }
        let Ok(chunk) = serde_json::from_str::<Value>(trimmed) else {
            return out;
        };
        if let Some(usage) = chunk.get("usage") {
            if let Some(i) = usage.get("prompt_tokens").and_then(Value::as_u64) {
                self.input_tokens = i;
            }
            if let Some(o) = usage.get("completion_tokens").and_then(Value::as_u64) {
                self.output_tokens = o;
            }
        }
        let Some(choice) = chunk
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|c| c.first())
        else {
            return out;
        };
        if let Some(fr) = choice.get("finish_reason").and_then(Value::as_str) {
            self.finish_reason = Some(fr.to_owned());
        }
        let Some(delta) = choice.get("delta") else {
            return out;
        };
        if let Some(text) = delta.get("content").and_then(Value::as_str) {
            if !text.is_empty() {
                let idx = match self.text_block_index {
                    Some(i) => i,
                    None => {
                        let i = self.next_block_index;
                        self.next_block_index += 1;
                        self.text_block_index = Some(i);
                        out.push(format!(
                            "event: content_block_start\ndata: {}\n\n",
                            json!({
                                "type": "content_block_start",
                                "index": i,
                                "content_block": { "type": "text", "text": "" }
                            })
                        ));
                        i
                    }
                };
                out.push(format!(
                    "event: content_block_delta\ndata: {}\n\n",
                    json!({
                        "type": "content_block_delta",
                        "index": idx,
                        "delta": { "type": "text_delta", "text": text }
                    })
                ));
            }
        }
        if let Some(tcs) = delta.get("tool_calls").and_then(Value::as_array) {
            for tc in tcs {
                let tc_idx = tc.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                let block_idx = match self.tool_blocks.get(&tc_idx).copied() {
                    Some(b) => b,
                    None => {
                        let b = self.next_block_index;
                        self.next_block_index += 1;
                        self.tool_blocks.insert(tc_idx, b);
                        let id = tc
                            .get("id")
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                            .unwrap_or_else(|| format!("toolu_{tc_idx}"));
                        let name = tc
                            .get("function")
                            .and_then(|f| f.get("name"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        out.push(format!(
                            "event: content_block_start\ndata: {}\n\n",
                            json!({
                                "type": "content_block_start",
                                "index": b,
                                "content_block": {
                                    "type": "tool_use",
                                    "id": id,
                                    "name": name,
                                    "input": {}
                                }
                            })
                        ));
                        b
                    }
                };
                if let Some(args) = tc
                    .get("function")
                    .and_then(|f| f.get("arguments"))
                    .and_then(Value::as_str)
                {
                    if !args.is_empty() {
                        out.push(format!(
                            "event: content_block_delta\ndata: {}\n\n",
                            json!({
                                "type": "content_block_delta",
                                "index": block_idx,
                                "delta": { "type": "input_json_delta", "partial_json": args }
                            })
                        ));
                    }
                }
            }
        }
        out
    }

    pub fn finish(&mut self) -> Vec<String> {
        if self.finished {
            return Vec::new();
        }
        self.finished = true;
        let mut out = Vec::new();
        self.ensure_started(&mut out);

        for idx in 0..self.next_block_index {
            out.push(format!(
                "event: content_block_stop\ndata: {}\n\n",
                json!({ "type": "content_block_stop", "index": idx })
            ));
        }

        let stop_reason = match self.finish_reason.as_deref() {
            Some("tool_calls") => "tool_use",
            Some("length") => "max_tokens",
            _ if !self.tool_blocks.is_empty() => "tool_use",
            _ => "end_turn",
        };
        out.push(format!(
            "event: message_delta\ndata: {}\n\n",
            json!({
                "type": "message_delta",
                "delta": { "stop_reason": stop_reason, "stop_sequence": Value::Null },
                "usage": {
                    "input_tokens": self.input_tokens,
                    "output_tokens": self.output_tokens,
                }
            })
        ));
        out.push("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".to_owned());
        out
    }
}
