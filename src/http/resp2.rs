use std::io::Write as _;

use redis::Value;

pub(super) fn write(value: Value, output: &mut Vec<u8>) {
    match value {
        Value::Nil => output.extend_from_slice(b"$-1\r\n"),
        Value::Int(number) => integer(number, output),
        Value::Okay => output.extend_from_slice(b"+OK\r\n"),
        Value::SimpleString(text) => {
            output.push(b'+');
            write_line(&text, output);
        }
        Value::BulkString(bytes) | Value::BigNumber(bytes) => bulk(&bytes, output),
        Value::VerbatimString { text, .. } => bulk(text.as_bytes(), output),
        Value::Double(number) => bulk(number.to_string().as_bytes(), output),
        Value::Boolean(value) => integer(i64::from(value), output),
        Value::Attribute { data, .. } => write(*data, output),
        Value::Array(items) | Value::Set(items) | Value::Push { data: items, .. } => {
            write!(output, "*{}\r\n", items.len()).unwrap();
            for item in items {
                write(item, output);
            }
        }
        Value::Map(entries) => {
            write!(output, "*{}\r\n", entries.len() * 2).unwrap();
            for (key, value) in entries {
                write(key, output);
                write(value, output);
            }
        }
        Value::ServerError(error) => write_error(&super::redis_error_message(&error), output),
        _ => output.extend_from_slice(b"$-1\r\n"),
    }
}

pub(super) fn write_error(message: &str, output: &mut Vec<u8>) {
    output.push(b'-');
    write_line(message, output);
}

fn integer(number: i64, output: &mut Vec<u8>) {
    write!(output, ":{number}\r\n").unwrap();
}

fn bulk(bytes: &[u8], output: &mut Vec<u8>) {
    write!(output, "${}\r\n", bytes.len()).unwrap();
    output.extend_from_slice(bytes);
    output.extend_from_slice(b"\r\n");
}

fn write_line(text: &str, output: &mut Vec<u8>) {
    output.extend(text.bytes().map(|byte| match byte {
        b'\r' | b'\n' => b' ',
        byte => byte,
    }));
    output.extend_from_slice(b"\r\n");
}
