import gleam/bytes_tree
import gleam/erlang/process.{type Subject}
import gleam/io
import gleam/otp/actor
import glisten

/// Messages that can be sent to a Session actor
pub type Message {
  /// Send a text message to the client
  SendToClient(message: String)
  /// Cleanup and shutdown
  Shutdown
}

/// Internal state of a Session actor
pub type State {
  State(user_id: String, connection: glisten.Connection(String))
}

/// Handle messages sent to the Session actor
fn handle_message(state: State, message: Message) -> actor.Next(State, Message) {
  case message {
    SendToClient(text) -> {
      // Send the message to the client via Glisten
      let bytes = bytes_tree.from_string(text)
      case glisten.send(state.connection, bytes) {
        Ok(_) -> Nil
        Error(_) -> {
          io.println("Failed to send message to user: " <> state.user_id)
        }
      }
      actor.continue(state)
    }

    Shutdown -> {
      io.println("Session shutting down for user: " <> state.user_id)
      actor.stop()
    }
  }
}

/// Start a new Session actor for a user connection
pub fn start(
  user_id: String,
  connection: glisten.Connection(String),
) -> Result(Subject(Message), actor.StartError) {
  io.println("Starting session for user: " <> user_id)
  let initial_state = State(user_id: user_id, connection: connection)

  case
    actor.new(initial_state)
    |> actor.on_message(handle_message)
    |> actor.start
  {
    Ok(started) -> Ok(started.data)
    Error(err) -> Error(err)
  }
}
