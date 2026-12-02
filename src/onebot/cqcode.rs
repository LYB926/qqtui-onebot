use crate::onebot::types::{Ob11Segment, value_to_string};
use anyhow::{Result, bail};
use serde_json::{Map, Value};

pub fn escape_cq_text(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '[' => out.push_str("&#91;"),
            ']' => out.push_str("&#93;"),
            _ => out.push(ch),
        }
    }
    out
}

pub fn escape_cq_param(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '[' => out.push_str("&#91;"),
            ']' => out.push_str("&#93;"),
            ',' => out.push_str("&#44;"),
            _ => out.push(ch),
        }
    }
    out
}

pub fn unescape_cq(s: &str) -> String {
    s.replace("&#91;", "[")
        .replace("&#93;", "]")
        .replace("&#44;", ",")
        .replace("&amp;", "&")
}

pub fn encode_segments_to_cq(segments: &[Ob11Segment]) -> String {
    let mut out = String::new();
    for seg in segments {
        if seg.kind == "text" {
            if let Some(t) = seg.get_str("text") {
                out.push_str(&escape_cq_text(&t));
            }
            continue;
        }
        out.push_str("[CQ:");
        out.push_str(&escape_cq_param(&seg.kind));
        for (k, v) in &seg.data {
            if let Some(val) = value_to_string(v) {
                out.push(',');
                out.push_str(&escape_cq_param(k));
                out.push('=');
                out.push_str(&escape_cq_param(&val));
            }
        }
        out.push(']');
    }
    out
}

pub fn decode_cq_code(input: &str) -> Vec<Ob11Segment> {
    let mut segments = Vec::new();
    let mut cursor = 0usize;
    let bytes = input.as_bytes();

    while cursor < bytes.len() {
        let rest = &input[cursor..];
        let Some(rel_start) = rest.find("[CQ:") else {
            let tail = unescape_cq(rest);
            if !tail.is_empty() {
                segments.push(Ob11Segment::text(tail));
            }
            break;
        };
        if rel_start > 0 {
            let text_part = unescape_cq(&rest[..rel_start]);
            if !text_part.is_empty() {
                segments.push(Ob11Segment::text(text_part));
            }
        }
        let cq_start = cursor + rel_start;
        let after_prefix = &input[cq_start + 4..];
        let Some(rel_end) = after_prefix.find(']') else {
            // Unclosed [CQ: — treat remainder as plain text
            let tail = unescape_cq(&input[cq_start..]);
            if !tail.is_empty() {
                segments.push(Ob11Segment::text(tail));
            }
            break;
        };
        let inner = &after_prefix[..rel_end];
        let mut parts = inner.split(',');
        let kind = unescape_cq(parts.next().unwrap_or("").trim());
        if !kind.is_empty() {
            let mut data = Map::new();
            for kv in parts {
                if let Some((k, v)) = kv.split_once('=') {
                    data.insert(unescape_cq(k.trim()), Value::String(unescape_cq(v)));
                }
            }
            segments.push(Ob11Segment { kind, data });
        }
        cursor = cq_start + 4 + rel_end + 1;
    }

    segments
}

pub fn parse_message_input(value: &Value, auto_escape: bool) -> Result<Vec<Ob11Segment>> {
    match value {
        Value::String(s) => {
            if auto_escape {
                if s.is_empty() {
                    Ok(vec![])
                } else {
                    Ok(vec![Ob11Segment::text(s.clone())])
                }
            } else {
                Ok(decode_cq_code(s))
            }
        }
        Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let seg: Ob11Segment = serde_json::from_value(item.clone())
                    .map_err(|e| anyhow::anyhow!("解析消息段失败：{e}"))?;
                out.push(seg);
            }
            Ok(out)
        }
        Value::Object(_) => {
            let seg: Ob11Segment = serde_json::from_value(value.clone())
                .map_err(|e| anyhow::anyhow!("解析单个消息段失败：{e}"))?;
            Ok(vec![seg])
        }
        _ => bail!("不支持的 message 字段类型"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cq_code_roundtrip_handles_special_characters() {
        let original = vec![
            Ob11Segment::text("你好 [世界] & 朋友,"),
            Ob11Segment::at("123456"),
            {
                let mut data = Map::new();
                data.insert(
                    "file".into(),
                    Value::String("https://a.example/x.png?a=1&b=2,3".into()),
                );
                Ob11Segment {
                    kind: "image".into(),
                    data,
                }
            },
        ];
        let encoded = encode_segments_to_cq(&original);
        assert_eq!(
            encoded,
            "你好 &#91;世界&#93; &amp; 朋友,[CQ:at,qq=123456][CQ:image,file=https://a.example/x.png?a=1&amp;b=2&#44;3]"
        );
        let decoded = decode_cq_code(&encoded);
        assert_eq!(decoded, original);
    }
}
