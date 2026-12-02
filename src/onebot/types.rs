use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ob11Segment {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub data: Map<String, Value>,
}

impl Ob11Segment {
    pub fn text(text: impl Into<String>) -> Self {
        let mut data = Map::new();
        data.insert("text".into(), Value::String(text.into()));
        Self {
            kind: "text".into(),
            data,
        }
    }

    pub fn at(qq: impl Into<String>) -> Self {
        let mut data = Map::new();
        data.insert("qq".into(), Value::String(qq.into()));
        Self {
            kind: "at".into(),
            data,
        }
    }

    pub fn face(id: impl Into<String>) -> Self {
        let mut data = Map::new();
        data.insert("id".into(), Value::String(id.into()));
        Self {
            kind: "face".into(),
            data,
        }
    }

    pub fn reply(id: i32) -> Self {
        let mut data = Map::new();
        data.insert("id".into(), Value::String(id.to_string()));
        Self {
            kind: "reply".into(),
            data,
        }
    }

    pub fn get_str(&self, key: &str) -> Option<String> {
        self.data.get(key).and_then(value_to_string)
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct ActionRequest {
    pub action: String,
    #[serde(default = "empty_object")]
    pub params: Value,
    #[serde(default)]
    pub echo: Option<Value>,
}

fn empty_object() -> Value {
    Value::Object(Map::new())
}

#[derive(Clone, Debug, Serialize)]
pub struct ActionResponse {
    pub status: &'static str,
    pub retcode: i32,
    pub data: Value,
    pub message: String,
    pub wording: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub echo: Option<Value>,
}

impl ActionResponse {
    pub fn ok(data: Value, echo: Option<Value>) -> Self {
        Self {
            status: "ok",
            retcode: 0,
            data,
            message: String::new(),
            wording: String::new(),
            echo,
        }
    }

    pub fn err(retcode: i32, msg: impl Into<String>, echo: Option<Value>) -> Self {
        let m = msg.into();
        Self {
            status: "failed",
            retcode,
            data: Value::Null,
            wording: m.clone(),
            message: m,
            echo,
        }
    }
}

pub fn value_to_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

pub fn param_str(params: &Value, key: &str) -> Option<String> {
    params
        .get(key)
        .and_then(value_to_string)
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

pub fn param_i32(params: &Value, key: &str) -> Option<i32> {
    let v = params.get(key)?;
    match v {
        Value::Number(n) => n.as_i64().and_then(|x| i32::try_from(x).ok()),
        Value::String(s) => s.trim().parse::<i32>().ok(),
        _ => None,
    }
}

pub fn param_bool(params: &Value, key: &str) -> Option<bool> {
    match params.get(key)? {
        Value::Bool(b) => Some(*b),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            _ => None,
        },
        Value::Number(n) => n.as_i64().map(|x| x != 0),
        _ => None,
    }
}

pub fn lifecycle_connect_event(self_id: i64, time: i64) -> Value {
    json!({
        "time": time,
        "self_id": self_id,
        "post_type": "meta_event",
        "meta_event_type": "lifecycle",
        "sub_type": "connect",
    })
}

pub fn heartbeat_event(self_id: i64, time: i64, online: bool, interval_ms: u64) -> Value {
    json!({
        "time": time,
        "self_id": self_id,
        "post_type": "meta_event",
        "meta_event_type": "heartbeat",
        "status": {
            "online": online,
            "good": online,
        },
        "interval": interval_ms,
    })
}
