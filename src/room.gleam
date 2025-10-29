import gleam/dict.{type Dict}
import gleam/erlang/process.{type Subject}
import gleam/int
import gleam/io
import gleam/otp/actor

/// Messages that can be sent to the Room actor
pub type Message {
  /// A user joins the room with their ID and message subject
  Join(user_id: String, subject: Subject(String))
  /// A user leaves the room
  Leave(user_id: String)
  /// Broadcast a message to all users in the room
  Broadcast(from_user_id: String, message: String)
  /// Get the current number of users (for debugging/monitoring)
  GetUserCount(reply: Subject(Int))
}

/// Internal state of the Room actor
pub type State {
  State(users: Dict(String, Subject(String)))
}

/// Handle messages sent to the Room actor
fn handle_message(state: State, message: Message) -> actor.Next(State, Message) {
  case message {
    Join(user_id, subject) -> {
      io.println("User " <> user_id <> " joined the room")
      let new_users = dict.insert(state.users, user_id, subject)
      let user_count = dict.size(new_users)
      io.println("Total users in room: " <> int.to_string(user_count))

      // Notify all users about the new join
      let join_message = "[System] User " <> user_id <> " joined the room\n"
      broadcast_to_all(new_users, join_message)

      actor.continue(State(users: new_users))
    }

    Leave(user_id) -> {
      io.println("User " <> user_id <> " left the room")
      let new_users = dict.delete(state.users, user_id)
      let user_count = dict.size(new_users)
      io.println("Total users in room: " <> int.to_string(user_count))

      // Notify remaining users about the departure
      let leave_message = "[System] User " <> user_id <> " left the room\n"
      broadcast_to_all(new_users, leave_message)

      actor.continue(State(users: new_users))
    }

    Broadcast(from_user_id, message) -> {
      io.println(
        "Broadcasting message from " <> from_user_id <> ": " <> message,
      )

      // Format the message with the sender's ID
      let formatted_message = "[" <> from_user_id <> "] " <> message <> "\n"

      // Send to all users except the sender
      dict.each(state.users, fn(user_id, subject) {
        case user_id == from_user_id {
          True -> Nil
          // Don't echo back to sender
          False -> process.send(subject, formatted_message)
        }
      })

      actor.continue(state)
    }

    GetUserCount(reply) -> {
      let count = dict.size(state.users)
      process.send(reply, count)
      actor.continue(state)
    }
  }
}

/// Helper function to broadcast a message to all users
fn broadcast_to_all(
  users: Dict(String, Subject(String)),
  message: String,
) -> Nil {
  dict.each(users, fn(_user_id, subject) { process.send(subject, message) })
}

/// Start a new Room actor
pub fn start() -> Result(Subject(Message), actor.StartError) {
  io.println("Starting room actor...")
  let initial_state = State(users: dict.new())

  case
    actor.new(initial_state)
    |> actor.on_message(handle_message)
    |> actor.start
  {
    Ok(started) -> Ok(started.data)
    Error(err) -> Error(err)
  }
}
