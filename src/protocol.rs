#[derive(Debug, PartialEq)]
pub enum Command {
    Add(String),
    Take, 
    Confirm(u64), 
}


pub fn parse_command(line: &str) -> Result<Command, String> {

    let clean = line.trim();

    let (command_name, instructions) = match clean.split_once(char::is_whitespace) {
        Some((name, rest)) => (name, rest.trim()), 
        None => (clean, ""),
    };

    match command_name {

        "TAKE" => {
            if instructions.is_empty() {
                Ok(Command::Take)
            }
            else {
                Err("UnexpectedArgument".to_string())
            }
        }

        "ADD" => {
            if instructions.is_empty() || instructions.contains("\r") || instructions.contains("\n") {
                Err("InvalidPayload".to_string())
            } else {
                Ok(Command::Add(instructions.to_string()))
            }
        }

        "CONFIRM" => {
            match instructions.parse::<u64>() {
               Ok(id) => Ok(Command::Confirm(id)),
               Err(_) => Err("InvalidId".to_string()),
            }
        },

        _ => Err("CommandNotFound".to_string()),

    }

}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_take() {
        assert_eq!(parse_command("TAKE\n"), Ok(Command::Take));
        assert_eq!(parse_command("TAKE\r\n"), Ok(Command::Take));
        assert_eq!(parse_command("TAKE 1\n"), Err("UnexpectedArgument".to_string()));
        assert_eq!(parse_command("take\n"), Err("CommandNotFound".to_string()));
    }

    #[test]
    fn test_parse_add() {
        assert_eq!(
            parse_command("ADD send email\n"),
            Ok(Command::Add("send email".to_string()))
        );
        assert_eq!(parse_command("ADD \n"), Err("InvalidPayload".to_string()));
        assert_eq!(parse_command("ADD\n"), Err("InvalidPayload".to_string()));
    }

    #[test]
    fn test_parse_confirm() {
        assert_eq!(parse_command("CONFIRM 1\n"), Ok(Command::Confirm(1)));
        assert_eq!(parse_command("CONFIRM 42\r\n"), Ok(Command::Confirm(42)));
        assert_eq!(parse_command("CONFIRM \n"), Err("InvalidId".to_string()));
        assert_eq!(parse_command("CONFIRM abc\n"), Err("InvalidId".to_string()));
        assert_eq!(parse_command("CONFIRM -1\n"), Err("InvalidId".to_string()));
    }
}





