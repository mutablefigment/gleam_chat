import gleam/bit_array
import gleam/erlang/process.{type Subject}
import gleam/io
import gleam/option
import gleam/otp/static_supervisor
import gleam/otp/supervision
import gleam/string
import glisten.{Packet}
import room
import session

pub fn main() {
  io.println("Starting chat server...")

  // Start the room actor first
  let assert Ok(room_subject) = room.start()
  io.println("Room actor started successfully")

  // Create the Glisten server with the room subject
  let glisten = glisten_runner(room_subject)

  // Start the supervisor with the Glisten server
  let assert Ok(_supervisor) =
    static_supervisor.new(static_supervisor.OneForOne)
    |> static_supervisor.add(glisten)
    |> static_supervisor.start

  io.println("Server running on port 9000")
  process.sleep_forever()
}

fn glisten_runner(
  room_subject: Subject(room.Message),
) -> supervision.ChildSpecification(static_supervisor.Supervisor) {
  glisten.new(
    fn(conn) { initial_conn_handler(conn, room_subject) },
    fn(state, msg, conn) { msg_callback(state, msg, conn, room_subject) },
  )
  |> glisten.supervised(9000)
}

/// State for each connection - holds session subject and user ID
pub type ConnectionState {
  ConnectionState(
    session_subject: Subject(session.Message),
    message_subject: Subject(String),
    user_id: String,
    room_subject: Subject(room.Message),
  )
}

fn initial_conn_handler(
  conn: glisten.Connection(String),
  room_subject: Subject(room.Message),
) -> #(ConnectionState, option.Option(process.Selector(String))) {
  // Get client info
  let client_info = glisten.get_client_info(conn)
  io.println("New connection from: " <> string.inspect(client_info))

  // Generate a unique user ID based on the process pid
  let user_id = "user_" <> string.inspect(process.self())

  // Create a message subject for receiving messages from the room
  let message_subject = process.new_subject()

  // Start a session actor for this connection
  let assert Ok(session_subject) = session.start(user_id, conn)

  // Register the user with the room
  process.send(room_subject, room.Join(user_id, message_subject))

  // Send welcome message
  process.send(
    session_subject,
    session.SendToClient(
      "Welcome to the chat room! Your ID: " <> user_id <> "\n",
    ),
  )

  // Create a selector to listen for messages from the room
  let selector =
    process.new_selector()
    |> process.select(message_subject)

  let state =
    ConnectionState(session_subject, message_subject, user_id, room_subject)

  #(state, option.Some(selector))
}

fn msg_callback(
  state: ConnectionState,
  msg: glisten.Message(String),
  _conn: glisten.Connection(String),
  _room_subject: Subject(room.Message),
) -> glisten.Next(ConnectionState, glisten.Message(String)) {
  case msg {
    // Handle incoming packet from client
    Packet(data) -> {
      // Convert the bit array to a string
      case bit_array.to_string(data) {
        Ok(text) -> {
          // Trim the message and check if it's not empty
          let trimmed = string.trim(text)
          case trimmed {
            "" -> Nil
            _ -> {
              // Send the message to the room for broadcasting
              process.send(
                state.room_subject,
                room.Broadcast(state.user_id, trimmed),
              )
            }
          }
        }
        Error(_) -> {
          io.println("Failed to decode message from " <> state.user_id)
        }
      }
      glisten.continue(state)
    }

    // Handle messages from the room to forward to the client
    glisten.User(message) -> {
      // Forward the message to the session actor
      process.send(state.session_subject, session.SendToClient(message))
      glisten.continue(state)
    }
  }
}
