# frozen_string_literal: true

require_relative "errors"
require_relative "native"

module Flezha
  # One outcome of a `call`, as its Response channel delivers it: the `request`
  # the call end sent, decoded back with the call's codec; the answer as
  # `value`, or the `error` the call ended in (a missed deadline is
  # `call.timeout`); `target`, the callee's instance id; and `created`, true
  # when this call started the callee.
  Response = Data.define(:request, :value, :error, :target, :created) do
    def ok? = error.nil?

    # The Response a controller's envelope carries, read by the core's
    # decoder; a payload that is no envelope raises `call.malformed_response`.
    # `decode` reads the request's and the answer's bytes.
    def self.decode(payload, decode, routed: false)
      Core.load_extension unless defined?(Native)
      target, created, request, value, error = Native.response_decode(payload)
      sent = decode.call(request)
      new(
        request: routed ? Routed.new(relay: "", channel: "", value: sent) : sent,
        value: error ? nil : decode.call(value),
        error: error && Error.from_document(error), target:, created:
      )
    end
  end

  # One request of a routed call end: the relay and entry channel it goes to,
  # the key that chooses a partition group's member, and the value, which is
  # all the call sends. A Response's request holds only that value.
  Routed = Data.define(:relay, :channel, :value, :key) do
    def initialize(relay:, channel:, value:, key: nil) = super

    # The request a model's tool call names: the entry of `callable` (as
    # `ctx.callable` gives it) called `name`, its `arguments` split into relay,
    # key and value as the MCP endpoint splits them. A name `callable` does not
    # hold raises `relay.not_allowed`.
    def self.from_tool(callable, name, arguments)
      entry = callable.find { |c| c["name"] == name }
      unless entry
        only = callable.map { |c| c["factory"] }.uniq.join(", ")
        raise Error.new("relay.not_allowed", target: name, only: only)
      end
      rest = arguments.transform_keys(&:to_s)
      relay, key = rest.delete("relay"), rest.delete("key")
      value = entry["argument"] ? rest[entry["argument"]] : rest
      new(relay: relay.is_a?(String) ? relay : "", channel: entry["channel"], value:,
          key: key.is_a?(String) ? key : nil)
    end
  end
end
