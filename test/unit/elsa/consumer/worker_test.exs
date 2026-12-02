defmodule Elsa.Consumer.WorkerTest do
  use ExUnit.Case

  import Checkov
  import Mock
  import ExUnit.CaptureLog
  import Elsa.Consumer.Worker, only: [kafka_message_set: 1, kafka_fetch_error: 1]
  import Elsa.Message, only: [kafka_message: 1]

  alias Elsa.Consumer.Worker
  alias Elsa.Group.Acknowledger

  describe "handle_info/2" do
    setup_with_mocks([
      {Acknowledger, [], [ack: fn _, _, _, _, _ -> :ok end]},
      {:brod_consumer, [], [ack: fn _, _ -> :ok end]}
    ]) do
      init_args = [
        connection: :test_name,
        topic: "test-topic",
        partition: 0,
        generation_id: 5,
        begin_offset: 13,
        handler: Elsa.Consumer.WorkerTest.Handler,
        handler_init_args: [],
        config: []
      ]

      messages =
        kafka_message_set(
          topic: "test-topic",
          partition: 0,
          messages: [
            kafka_message(offset: 13, key: "key1", value: "value1"),
            kafka_message(offset: 14, key: "key2", value: "value2")
          ]
        )

      {:ok, messages: messages, state: create_state(init_args)}
    end

    data_test "handler can specifiy offset to ack", %{messages: messages, state: state} do
      set_handler(fn messages ->
        offset = messages |> List.first() |> Map.get(:offset)
        {ack, offset}
      end)

      Worker.handle_info({:some_pid, messages}, state)

      assert_called(Acknowledger.ack(:test_name, "test-topic", 0, 5, 13))

      where(ack: [:ack, :acknowledge])
    end

    data_test "handler can say #{response}", %{messages: messages, state: state} do
      set_handler(fn _messags -> response end)

      Worker.handle_info({:some_pid, messages}, state)

      assert_not_called(Acknowledger.ack(:test_name, "test-topic", 0, :_, :_))
      where(response: [:no_ack, :noop])
    end

    test "handler can say to continue to consume the ack but not ack consumer group", %{
      messages: messages,
      state: state
    } do
      set_handler(fn _messages -> :continue end)

      Worker.handle_info({:some_pid, messages}, state)

      assert_not_called(Acknowledger.ack(:test_name, "test-topic", 0, :_, :_))
      assert_called(:brod_consumer.ack(:_, 14))
    end

    data_test "acking without a generation_id continues to consume messages", %{
      messages: messages,
      state: state
    } do
      set_handler(fn msgs ->
        offset = msgs |> List.first() |> Map.get(:offset)
        {ack, offset}
      end)

      Worker.handle_info({:some_pid, messages}, Map.put(state, :generation_id, nil))
      assert_not_called(Acknowledger.ack(:test_name, "test-topic", 0, :_, :_))
      assert_called(:brod_consumer.ack(:_, 13))

      where ack: [:ack, :acknowledge]
    end
  end

  describe "handle_info/2 retry" do
    setup_with_mocks([
      {Acknowledger, [], [ack: fn _, _, _, _, _ -> :ok end]},
      {:brod_consumer, [], [unsubscribe: fn _, _ -> :ok end, subscribe: fn _, _, _ -> :ok end, ack: fn _, _ -> :ok end]}
    ]) do
      consumer_pid = spawn(fn -> :ok end)
      # retry_base_delay: 0 makes the backoff timer fire immediately so tests stay fast.
      state = build_worker_state(consumer_pid: consumer_pid, config: [retry_base_delay: 0])

      messages =
        kafka_message_set(
          topic: "test-topic",
          partition: 0,
          messages: [
            kafka_message(offset: 13, key: "key1", value: "value1"),
            kafka_message(offset: 14, key: "key2", value: "value2")
          ]
        )

      {:ok, state: state, consumer_pid: consumer_pid, messages: messages}
    end

    test "unsubscribes at once and re-subscribes at the offset only when the backoff timer fires", %{
      state: state,
      consumer_pid: consumer_pid,
      messages: messages
    } do
      set_handler(fn _messages -> {:retry, 14} end)

      assert {:noreply, waiting} = Worker.handle_info({consumer_pid, messages}, state)

      assert waiting.offset == 14
      assert waiting.retry_attempts == 1
      assert_called_exactly(:brod_consumer.unsubscribe(consumer_pid, self()), 1)
      assert_not_called(:brod_consumer.subscribe(:_, :_, :_))

      assert_receive {:resubscribe, ref}
      assert ref == waiting.retry_ref

      assert {:noreply, resumed} = Worker.handle_info({:resubscribe, ref}, waiting)
      assert resumed.retry_ref == nil
      # the consumer config (here just the backoff setting) is passed through to brod with the offset
      assert_called_exactly(:brod_consumer.subscribe(consumer_pid, self(), begin_offset: 14, retry_base_delay: 0), 1)
    end

    test "acks the offset below the retry offset, since the handler is saying those are done", %{
      state: state,
      consumer_pid: consumer_pid,
      messages: messages
    } do
      set_handler(fn _messages -> {:retry, 14} end)

      assert {:noreply, _} = Worker.handle_info({consumer_pid, messages}, state)

      # 13 is done, 14 (the retry offset) is not: committing 13 means a restart resumes at 14
      assert_called_exactly(Acknowledger.ack(:test_name, "test-topic", 0, 5, 13), 1)
      assert_called_exactly(Acknowledger.ack(:_, :_, :_, :_, :_), 1)
      assert_not_called(:brod_consumer.ack(:_, :_))
    end

    test "acks through the consumer for a simple consumer (no generation_id)", %{
      state: state,
      consumer_pid: consumer_pid,
      messages: messages
    } do
      set_handler(fn _messages -> {:retry, 14} end)

      assert {:noreply, _} = Worker.handle_info({consumer_pid, messages}, %{state | generation_id: nil})

      assert_called_exactly(:brod_consumer.ack(consumer_pid, 13), 1)
      assert_not_called(Acknowledger.ack(:_, :_, :_, :_, :_))
    end

    test "acks nothing when retrying from the first offset of the batch", %{
      state: state,
      consumer_pid: consumer_pid,
      messages: messages
    } do
      set_handler(fn _messages -> {:retry, 13} end)

      assert {:noreply, _} = Worker.handle_info({consumer_pid, messages}, state)

      assert_not_called(Acknowledger.ack(:_, :_, :_, :_, :_))
      assert_not_called(:brod_consumer.ack(:_, :_))
    end

    test "never acks offset -1 when retrying from offset 0", %{state: state, consumer_pid: consumer_pid} do
      set_handler(fn _messages -> {:retry, 0} end)

      batch_from_zero =
        kafka_message_set(
          topic: "test-topic",
          partition: 0,
          messages: [kafka_message(offset: 0, key: "k", value: "v0"), kafka_message(offset: 1, key: "k", value: "v1")]
        )

      assert {:noreply, %{offset: 0}} = Worker.handle_info({consumer_pid, batch_from_zero}, state)

      assert_not_called(Acknowledger.ack(:_, :_, :_, :_, :_))
      assert_not_called(:brod_consumer.ack(:_, :_))
    end

    test "acks nothing when retrying from before the batch (those offsets belong to an earlier batch)", %{
      state: state,
      consumer_pid: consumer_pid,
      messages: messages
    } do
      set_handler(fn _messages -> {:retry, 10} end)

      assert {:noreply, %{offset: 10}} = Worker.handle_info({consumer_pid, messages}, state)

      assert_not_called(Acknowledger.ack(:_, :_, :_, :_, :_))
      assert_not_called(:brod_consumer.ack(:_, :_))
    end

    test "does not ack when the retry is rejected for being past the batch", %{
      state: state,
      consumer_pid: consumer_pid,
      messages: messages
    } do
      set_handler(fn _messages -> {:retry, 20} end)

      assert_raise ArgumentError, fn -> Worker.handle_info({consumer_pid, messages}, state) end

      assert_not_called(Acknowledger.ack(:_, :_, :_, :_, :_))
    end

    test "ignores a resubscribe timer that is no longer current", %{state: state} do
      state = %{state | retry_ref: make_ref()}

      assert {:noreply, ^state} = Worker.handle_info({:resubscribe, make_ref()}, state)
      assert_not_called(:brod_consumer.subscribe(:_, :_, :_))
    end

    test "counts consecutive retries and resets the count on an ack", %{
      state: state,
      consumer_pid: consumer_pid,
      messages: messages
    } do
      set_handler(fn _messages -> {:retry, 13} end)
      assert {:noreply, first} = Worker.handle_info({consumer_pid, messages}, state)
      assert {:noreply, resumed} = Worker.handle_info({:resubscribe, first.retry_ref}, first)

      assert {:noreply, second} = Worker.handle_info({consumer_pid, messages}, resumed)
      assert second.retry_attempts == 2

      # switch the handler to acking
      Agent.update(Elsa.Consumer.WorkerTest, fn _ -> fn _messages -> :ack end end)

      assert {:noreply, acked} = Worker.handle_info({consumer_pid, messages}, second)
      assert acked.retry_attempts == 0
    end

    test "drops message sets brod already sent past the retry offset", %{
      state: state,
      consumer_pid: consumer_pid,
      messages: messages
    } do
      set_handler(fn _messages -> {:retry, 13} end)

      stale = kafka_message_set(topic: "test-topic", partition: 0, messages: [kafka_message(offset: 20)])
      other_pid = spawn(fn -> :ok end)
      send(self(), {consumer_pid, stale})
      send(self(), {consumer_pid, stale})
      send(self(), {other_pid, stale})

      assert {:noreply, _} = Worker.handle_info({consumer_pid, messages}, state)

      refute_received {^consumer_pid, _}
      # message sets from other senders are left alone
      assert_received {^other_pid, _}
    end

    test "a stale offset_out_of_range from brod does not stop the retry from resuming at the retry offset", %{
      state: state,
      consumer_pid: consumer_pid,
      messages: messages
    } do
      state = %{state | config: [retry_base_delay: 0, begin_offset: :latest]}
      set_handler(fn _messages -> {:retry, 14} end)

      # While the handler was working on 13..14, brod was prefetching further ahead, hit a
      # missing offset, and sent this error. It is already in the worker's mailbox when the
      # handler returns the retry.
      send(self(), {consumer_pid, kafka_fetch_error(error_code: :offset_out_of_range)})

      assert {:noreply, waiting} = Worker.handle_info({consumer_pid, messages}, state)

      # Let the worker handle whatever is left in its mailbox, in order, like the GenServer
      # would: any leftover brod messages, then the backoff timer.
      run_mailbox(waiting)

      # The only subscribe should be the retry's, at 14. Without the fix, the stale error
      # resubscribes at :latest and then the timer subscribes at :latest again: 14 is skipped.
      assert subscribed_offsets() == [14]
    end

    test "retrying past the end of the batch is rejected, because it would skip messages", %{
      state: state,
      consumer_pid: consumer_pid,
      messages: messages
    } do
      # The batch is offsets 13..14. Offsets 15..19 have never been handled, so restarting
      # at 20 would skip them.
      set_handler(fn _messages -> {:retry, 20} end)

      assert_raise ArgumentError, ~r/offset 20.*13..14/, fn -> Worker.handle_info({consumer_pid, messages}, state) end
      assert_not_called(:brod_consumer.subscribe(:_, :_, :_))
      assert_not_called(:brod_consumer.unsubscribe(:_, :_))
    end

    test "retrying from the last offset of the batch is allowed", %{
      state: state,
      consumer_pid: consumer_pid,
      messages: messages
    } do
      set_handler(fn _messages -> {:retry, 14} end)

      assert {:noreply, %{offset: 14}} = Worker.handle_info({consumer_pid, messages}, state)
    end

    test "keeps the handler state returned alongside the retry", %{
      state: state,
      consumer_pid: consumer_pid,
      messages: messages
    } do
      defmodule StatefulRetryHandler do
        use Elsa.Consumer.MessageHandler
        def handle_messages(_messages, state), do: {:retry, 13, Map.put(state, :attempts, 1)}
      end

      state = %{state | handler: StatefulRetryHandler, handler_state: %{}}

      assert {:noreply, %{handler_state: %{attempts: 1}}} = Worker.handle_info({consumer_pid, messages}, state)
    end

    test "stops with :resubscribe_failed when re-subscribing fails", %{
      state: state,
      consumer_pid: consumer_pid,
      messages: messages
    } do
      set_handler(fn _messages -> {:retry, 13} end)
      state = %{state | config: [retry_base_delay: 0, subscribe_delay: 0]}

      assert {:noreply, waiting} = Worker.handle_info({consumer_pid, messages}, state)

      with_mock :brod_consumer, subscribe: fn _, _, _ -> {:error, :no_leader} end do
        assert {:stop, {:resubscribe_failed, :failed_subscription}, _} =
                 Worker.handle_info({:resubscribe, waiting.retry_ref}, waiting)
      end
    end
  end

  describe "backoff_delay/2" do
    test "stays within 0..min(max, base * 2^attempts)" do
      config = [retry_base_delay: 100, retry_max_delay: 5_000]

      for {attempts, cap} <- [{0, 100}, {1, 200}, {2, 400}, {5, 3_200}, {6, 5_000}, {40, 5_000}],
          _ <- 1..200 do
        delay = Worker.backoff_delay(attempts, config)
        assert delay >= 0 and delay <= cap, "attempt #{attempts}: #{delay} not in 0..#{cap}"
      end
    end

    test "is jittered rather than a fixed delay" do
      delays = for _ <- 1..200, do: Worker.backoff_delay(3, retry_base_delay: 1_000, retry_max_delay: 30_000)
      assert length(Enum.uniq(delays)) > 1
    end

    test "is always 0 with a base delay of 0" do
      assert Worker.backoff_delay(10, retry_base_delay: 0) == 0
    end
  end

  describe "handle_info/2 offset_out_of_range" do
    setup_with_mocks([
      {:brod_consumer, [], [subscribe: fn _, _, _ -> :ok end, ack: fn _, _ -> :ok end]}
    ]) do
      # consumer_pid is a distinct process from the test process so that
      # assertions on subscribe/3's first arg meaningfully pin it (a pid-swap
      # regression in the worker would then be caught).
      consumer_pid = spawn(fn -> :ok end)
      state = build_worker_state(consumer_pid: consumer_pid)

      {:ok, state: state, consumer_pid: consumer_pid}
    end

    test "re-subscribes in place and stays alive, resetting offset to :undefined", %{
      state: state,
      consumer_pid: consumer_pid
    } do
      res = Worker.handle_info({consumer_pid, kafka_fetch_error(error_code: :offset_out_of_range)}, state)
      assert {:noreply, new_state} = res

      assert new_state.offset == :undefined
      # Exactly once — a retry-loop regression (re-subscribing repeatedly) would fail this.
      assert_called_exactly(:brod_consumer.subscribe(consumer_pid, :_, begin_offset: :latest), 1)
    end

    test "re-subscribes using config begin_offset when set", %{
      state: state,
      consumer_pid: consumer_pid
    } do
      state = %{state | config: [begin_offset: :earliest]}

      assert {:noreply, _new_state} =
               Worker.handle_info({consumer_pid, kafka_fetch_error(error_code: :offset_out_of_range)}, state)

      assert_called_exactly(:brod_consumer.subscribe(consumer_pid, :_, begin_offset: :earliest), 1)
    end

    test "other fetch-error codes are logged and the worker stays alive without re-subscribing", %{
      state: state,
      consumer_pid: consumer_pid
    } do
      error = kafka_fetch_error(error_code: :unknown_topic_or_partition, error_desc: "nope")

      log =
        capture_log(fn ->
          assert {:noreply, ^state} = Worker.handle_info({consumer_pid, error}, state)
        end)

      assert log =~ "unknown_topic_or_partition"
      assert_not_called(:brod_consumer.subscribe(:_, :_, :_))
    end

    test "ignores fetch_error casts from a non-matching consumer_pid (guard)", %{state: state} do
      other_pid = spawn(fn -> :ok end)

      # A stale/previous consumer pid must not trigger a re-subscribe of the current
      # consumer. With no matching clause the message is not acted on (it does not
      # call subscribe); the worker raises rather than silently re-subscribing.
      assert_raise FunctionClauseError, fn ->
        Worker.handle_info({other_pid, kafka_fetch_error(error_code: :offset_out_of_range)}, state)
      end

      assert_not_called(:brod_consumer.subscribe(:_, :_, :_))
    end
  end

  describe "handle_info/2 offset_out_of_range fail-loud" do
    setup_with_mocks([
      {:brod_consumer, [], [subscribe: fn _, _, _ -> {:error, :no_leader} end, ack: fn _, _ -> :ok end]}
    ]) do
      consumer_pid = spawn(fn -> :ok end)
      # subscribe_delay: 0 keeps the retry backoff instant instead of mocking
      # Process.sleep/1, so the fail-loud path resolves without the ~4s wait.
      state = build_worker_state(consumer_pid: consumer_pid, config: [subscribe_delay: 0])

      {:ok, state: state, consumer_pid: consumer_pid}
    end

    test "stops with :resubscribe_failed and preserves original state", %{
      state: state,
      consumer_pid: consumer_pid
    } do
      # The stop returns the ORIGINAL state (not the offset: :undefined copy) so
      # supervisors/manager see the offset that failed.
      assert {:stop, {:resubscribe_failed, :failed_subscription}, ^state} =
               Worker.handle_info({consumer_pid, kafka_fetch_error(error_code: :offset_out_of_range)}, state)
    end
  end

  defp build_worker_state(overrides) do
    base = %{
      connection: :test_name,
      topic: "test-topic",
      partition: 0,
      generation_id: 5,
      offset: 13,
      handler: Elsa.Consumer.WorkerTest.Handler,
      handler_init_args: [],
      config: [],
      consumer_pid: nil
    }

    struct(Worker.State, Map.merge(base, Map.new(overrides)))
  end

  defp create_state(init_args) do
    state =
      init_args
      |> Enum.into(%{})
      |> Map.delete(:begin_offset)
      |> Map.put(:offset, 13)

    struct(Worker.State, state)
  end

  defp set_handler(handler) do
    start_supervised(%{id: :agent1, start: {Agent, :start_link, [fn -> handler end, [name: __MODULE__]]}})
  end

  # Feeds every message in the test process's mailbox to Worker.handle_info/2, one at a time,
  # until nothing arrives for 100ms (long enough for a 0ms backoff timer to fire).
  defp run_mailbox(state) do
    receive do
      msg ->
        {:noreply, state} = Worker.handle_info(msg, state)
        run_mailbox(state)
    after
      100 -> state
    end
  end

  # The begin_offset of every :brod_consumer.subscribe call, in order.
  defp subscribed_offsets do
    for {_pid, {:brod_consumer, :subscribe, [_consumer, _subscriber, opts]}, _result} <- call_history(:brod_consumer),
        do: Keyword.fetch!(opts, :begin_offset)
  end
end

defmodule Elsa.Consumer.WorkerTest.Handler do
  use Elsa.Consumer.MessageHandler

  def handle_messages(messages) do
    function = Agent.get(Elsa.Consumer.WorkerTest, fn s -> s end)
    function.(messages)
  end
end
