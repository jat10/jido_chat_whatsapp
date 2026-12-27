defmodule Jido.Chat.WhatsApp.Storage.Manifest do
  @moduledoc """
  Versioned logical schemas for WhatsApp protocol storage records.

  Each record belongs to a single connection profile. Consumers use the full
  `{profile, namespace, key}` identity within their authorized host scope.
  The manifest describes the terms exchanged with the protocol storage adapter
  and can be read without starting a connection or storage backend.

  Check `version/0` against the versions your consumer supports before using
  the definitions. Changes to namespaces, keys, or value shapes increment the
  version. Storage allocation is managed independently by `Storage.Policy`.
  Hosts own physical database types, encryption, and migrations.

  Field names in map and struct shapes are atoms. `{:optional, shape}` allows a
  field to be absent, while `{:nullable, shape}` allows a present field to be
  `nil`. Open maps allow additional fields that consumers should preserve.
  Top-level tuple positions are named in order by `:tuple_fields`.
  Struct module names are strings. `:binary` describes opaque bytes, `:string`
  describes UTF-8 text, and `:base64` describes standard padded Base64 text.
  """

  @typedoc "A logical Elixir term shape. Optional descriptors apply to named map fields."
  @type shape ::
          :atom
          | :base64
          | :binary
          | :boolean
          | :integer
          | :non_neg_integer
          | :string
          | {:binary, pos_integer()}
          | {:enum, [term()]}
          | {:literal, term()}
          | {:one_of, [shape()]}
          | {:list, shape()}
          | {:tuple, [shape()]}
          | {:map, fields()}
          | {:open_map, fields()}
          | {:dynamic_map, shape(), shape()}
          | {:struct, String.t(), fields()}
          | {:nullable, shape()}
          | {:optional, shape()}

  @typedoc "Named fields of a map or struct, with optionality encoded in their shapes."
  @type fields :: %{optional(atom()) => shape()}

  @typedoc "A profile-scoped namespace definition and the events that can change its records."
  @type definition :: %{
          optional(:tuple_fields) => [atom()],
          namespace: String.t(),
          profile: shape(),
          key: shape(),
          key_format: String.t(),
          value: shape(),
          changes: [String.t()]
        }

  @version 1

  @key_pair {:map, %{public: :binary, private: :binary}}
  @account {:struct, "Amarula.Protocol.Proto.ADVSignedDeviceIdentity",
            %{
              details: {:nullable, :binary},
              accountSignatureKey: {:nullable, :binary},
              accountSignature: {:nullable, :binary},
              deviceSignature: {:nullable, :binary},
              __unknown_fields__:
                {:list, {:tuple, [:non_neg_integer, :non_neg_integer, {:one_of, [:non_neg_integer, :binary]}]}},
              __protobuf__: {:literal, true}
            }}
  @signal_identity {:map,
                    %{
                      identifier: {:map, %{name: :string, deviceId: :non_neg_integer}},
                      identifierKey: :binary
                    }}
  @creds {:open_map,
          %{
            noise_key: @key_pair,
            signed_identity_key: @key_pair,
            signed_pre_key: {:map, %{key_pair: @key_pair, key_id: :non_neg_integer, signature: :binary}},
            registration_id: :non_neg_integer,
            adv_secret_key: :base64,
            next_pre_key_id: :non_neg_integer,
            first_unuploaded_pre_key_id: :non_neg_integer,
            pre_keys: {:dynamic_map, :non_neg_integer, @key_pair},
            me:
              {:nullable,
               {:open_map, %{id: :string, name: {:nullable, :string}, lid: {:optional, {:nullable, :string}}}}},
            account: {:nullable, @account},
            signal_identities: {:list, @signal_identity},
            platform: {:nullable, :string},
            pairing_ephemeral_key_pair: @key_pair,
            pairing_code: {:nullable, :string},
            registered: :boolean,
            routing_info: {:optional, :binary},
            account_settings: {:optional, {:open_map, %{default_disappearing_mode: {:optional, {:nullable, :string}}}}}
          }}

  @chain {:map,
          %{
            chain_type: {:enum, [1, 2]},
            chain_key: {:map, %{counter: :integer, key: {:nullable, :binary}}},
            message_keys: {:dynamic_map, :non_neg_integer, :binary}
          }}
  @session_entry {:map,
                  %{
                    registration_id: {:nullable, :non_neg_integer},
                    current_ratchet:
                      {:map,
                       %{
                         root_key: :binary,
                         ephemeral_key_pair: @key_pair,
                         last_remote_ephemeral_key: :binary,
                         previous_counter: :integer
                       }},
                    index_info:
                      {:map,
                       %{
                         created: :integer,
                         used: :integer,
                         remote_identity_key: :binary,
                         base_key: :binary,
                         base_key_type: {:enum, [1, 2]},
                         closed: :integer
                       }},
                    chains: {:dynamic_map, :base64, @chain},
                    pending_pre_key:
                      {:optional,
                       {:nullable,
                        {:map,
                         %{
                           signed_key_id: :non_neg_integer,
                           base_key: :binary,
                           pre_key_id: {:optional, :non_neg_integer}
                         }}}}
                  }}

  @sender_chain_key {:struct, "Amarula.Protocol.Signal.Group.SenderChainKey",
                     %{iteration: :non_neg_integer, seed: :binary}}
  @sender_message_key {:struct, "Amarula.Protocol.Signal.Group.SenderMessageKey",
                       %{iteration: :non_neg_integer, seed: :binary, iv: :binary, cipher_key: :binary}}
  @sender_key_state {:struct, "Amarula.Protocol.Signal.Group.SenderKeyState",
                     %{
                       sender_key_id: :non_neg_integer,
                       sender_chain_key: @sender_chain_key,
                       sender_signing_key: {:map, %{public: :binary, private: {:nullable, :binary}}},
                       sender_message_keys: {:list, @sender_message_key}
                     }}
  @sender_key_record {:struct, "Amarula.Protocol.Signal.Group.SenderKeyRecord",
                      %{sender_key_states: {:list, @sender_key_state}}}

  @device {:map, %{user: :string, device: :non_neg_integer, server: :string, jid: :string}}

  @schemas %{
    "creds" => %{
      key: {:literal, :self},
      key_format: "The singleton atom :self.",
      value: @creds,
      changes: [
        "Fresh pairing initializes the key pairs, registration ID, advertisement secret and registration state.",
        "A QR refresh may rotate adv_secret_key before pairing. Link-code pairing sets me and pairing_code, then updates adv_secret_key and registered on completion.",
        "Device pairing sets account, me and platform and adds a signal identity. Login can update me.lid.",
        "A push-name history import can update me.name when sync_history is enabled. sync_full_history only controls the history depth requested at pairing.",
        "Pre-key uploads and retry-receipt key reservations update both pre-key counters and the pre_keys map. Inbound processing can remove consumed keys.",
        "Edge-routing updates add or change routing_info. Account notifications can set account_settings.default_disappearing_mode independently of app-state synchronization."
      ]
    },
    "session" => %{
      key: :string,
      key_format: "Signal address <user>.<device> or <user>_<domainType>.<device>.",
      value: {:map, %{sessions: {:dynamic_map, :base64, @session_entry}}},
      changes: [
        "Session establishment and direct messaging change entries and ratchet state. Identity changes and retries can replace or remove sessions.",
        "Learning a LID during contact or device discovery can move a phone-number session to its LID address. History imports can add mappings without moving sessions."
      ]
    },
    "sender_key" => %{
      key: :string,
      key_format: "Sender key name <groupJid>::<senderId>::<device> with a domain suffix on non-default sender IDs.",
      value: @sender_key_record,
      changes: [
        "Group sends, incoming key distributions and group message processing create or update the sender's states."
      ]
    },
    "device_list" => %{
      key: :string,
      key_format: "JID user part without server or device.",
      value: {:tuple, [:integer, {:list, @device}]},
      tuple_fields: [:stored_at_ms, :devices],
      changes: [
        "Device discovery replaces the {stored_at_ms, devices} tuple. Device-change notifications invalidate entries. Amarula treats entries at least one hour old as cache misses."
      ]
    },
    "lid_mapping" => %{
      key: :string,
      key_format:
        "Forward <pnUser> stores a LID user. Reverse <lidUser>_reverse stores a phone-number user. Both values are bare JID user strings.",
      value: :string,
      changes: [
        "Messaging and contact or device discovery can learn mappings. Imported mappings also arrive when sync_history is enabled."
      ]
    },
    "tctoken" => %{
      key: :string,
      key_format: "Normalized account-level JID with its server suffix. Uses the LID JID when known.",
      value:
        {:map,
         %{
           token: {:optional, :binary},
           timestamp: {:optional, :integer},
           sender_timestamp: {:optional, {:nullable, :integer}}
         }},
      changes: [
        "Notifications, issuance replies and enabled history imports can update the token and its issue timestamp in Unix seconds.",
        "Local issuance can write only sender_timestamp in Unix seconds while the peer token is absent. Expiry is evaluated on read."
      ]
    },
    "app_state_sync_key" => %{
      key: :base64,
      key_format: "Base64-encoded app-state key ID.",
      value: :binary,
      changes: [
        "Incoming key shares from the linked account store the raw key bytes even when sync_app_state is disabled."
      ]
    },
    "app_state_version" => %{
      key: :string,
      key_format: "App-state collection name such as regular or critical_block.",
      value:
        {:map,
         %{
           version: :non_neg_integer,
           hash: {:binary, 128},
           index_value_map: {:dynamic_map, :base64, :binary}
         }},
      changes: [
        "App-state sync replies update the version, LT hash and map from Base64 index MACs to raw value MACs.",
        "sync_app_state gates automatic sync. Explicit force-resync can reset the collection and request sync even when the flag is disabled."
      ]
    }
  }

  @definitions Map.new(@schemas, fn {namespace, fields} ->
                 {namespace, Map.merge(fields, %{namespace: namespace, profile: {:one_of, [:atom, :string]}})}
               end)

  @doc "Returns the logical schema version."
  @spec version() :: pos_integer()
  def version, do: @version

  @doc "Returns all namespace definitions, keyed by namespace string."
  @spec all() :: %{String.t() => definition()}
  def all, do: @definitions

  @doc "Returns a definition for an atom or string namespace, or `nil` if it is unknown."
  @spec schema(atom() | String.t()) :: definition() | nil
  def schema(namespace) when is_atom(namespace), do: schema(Atom.to_string(namespace))
  def schema(namespace) when is_binary(namespace), do: Map.get(@definitions, namespace)
end
