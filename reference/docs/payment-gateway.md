# The payment gateway

`gateway` is the service through which a bank receives transfers from the networks outside of it, which are the clearing systems of central banks and of SEPA, SWIFT, public ledgers and the Canton Network. It converts what a network delivers into one format and passes each transfer on to the bank's own services, as an event or, when the network demands an answer within seconds, in a call. It also sends the money back when a payment cannot be credited. `incoming-payments` and every other service behind it know this one service and no network.

This document describes the division of `gateway` into a common part and one module for each network, and what each of them does. The service is not part of the first version of the framework and is not written. Its contract `proto/gateway/v1/events.proto` exists, because `incoming-payments` consumes its events. The statements about SEPA come from the SEPA Credit Transfer rulebook of 2025, document EPC125-05, and from Regulation (EU) 2024/886, which was read in a reprint and not in the Official Journal. The lengths of the SWIFT fields come from its CBPR+ usage guideline. The other statements about SWIFT come from secondary sources and have to be checked before the module is written.

## The parts

`gateway` consists of a common part and of network modules. Everything that differs between networks lies in a module, and everything that is the same for all of them lies in the common part.

```
SEPA      ->  SEPA module      \
SWIFT     ->  SWIFT module      \
Ethereum  ->  Ethereum module    >  common part  ->  IncomingTransferReceived  ->  incoming-payments
Canton    ->  Canton module     /
other     ->  other module     /
```

| Work | Part |
| --- | --- |
| The connection to the network and its acknowledgements | Module |
| The check of a message against the rules of the network | Module |
| The moment from which a transfer is final | Module |
| The tenant to which a message is addressed | Module |
| The conversion of a message into `transfer.v1.IncomingTransfer` | Module |
| The return message and the reason code of the network | Module |
| The storage of the original message | Common part |
| The recognition of a repeated message | Common part |
| The `transfer_id`, and the network to which it belongs | Common part |
| The published events, and the calls for urgent payments | Common part |

A module is a Go package of the service `gateway`. A new network therefore adds a package and changes no other service. A module becomes a service of its own when there is a reason for it, such as a security zone that a network demands, or a fault in one network that must not stop the others. The common part then receives the converted payments from that service, and the contract towards `incoming-payments` stays as it is.

SEPA and SWIFT are separate modules although both use messages of ISO 20022. Both send a payment as the message `pacs.008` and return one as `pacs.004`, and they differ in the fields that are allowed or required and in the connection. The codec for ISO 20022 is the shared module "Message formats" of the founding description, and a network module holds only the rules of its network.

## Receiving a payment

A transfer that is not urgent passes through five steps, and the bank acknowledges it to the network only after the last one. A process that stops before that receives the message again and loses nothing. A public ledger expects no acknowledgement, so its module stores how far it has read in the same transaction.

1. **The module checks the message** against the rules of its network.
2. **The module determines the tenant** from the bank that the network names as the receiver, or on a ledger from the bank that owns the address of the receiver. The message is refused when this bank is no tenant of the environment.
3. **The module converts the message** into `transfer.v1.IncomingTransfer`. The conversion is a function without access to the network or the database, so sample messages of the network test it.
4. **The common part looks for an earlier message** with the same identity, which the section "Repeated messages" describes.
5. **The common part stores the result in one transaction.** It holds the original message and the new `transfer_id` with its network. When the transfer is final already, it also holds the event `IncomingTransferReceived`, which the outbox publishes.

The original message is kept unchanged, because it is the evidence of what the other bank sent. It contains names and accounts, so its column is classified and encrypted, and it is kept as long as the payment.

A message that a module cannot convert is stored with the reason and publishes no event. A module never fills a missing value with a guess and never shortens a value that is too long, because `incoming-payments` could not tell such a payment from a correct one.

### The moment of publication

`gateway` publishes `IncomingTransferReceived` when the network can no longer take the transfer back. The services behind the gateway credit a customer on the ground of this event, and they have no way to undo a credit when a network withdraws the transfer afterwards. Each module therefore decides by the rules of its network when a transfer is final.

A message can arrive before that moment, as a SWIFT message usually does. `gateway` stores and acknowledges it without an event, and a later transaction records the event when the module learns that the transfer is final. A module for a ledger reads only the part of the ledger that is final, so it never has to wait with a stored transfer.

| Network | A transfer is final when |
| --- | --- |
| A clearing system of a central bank, such as T2 | The system has settled it |
| SEPA | The clearing system has settled the batch that contains it |
| SWIFT | The account of the bank at its correspondent bank has received the money |
| Ethereum | The network has finalised the block that contains it |
| Bitcoin | The block that contains it has a number of blocks behind it, which the bank sets |
| Canton | The participant node of the bank has received the transaction as committed |

The SWIFT message alone is not enough, because it announces the money and does not move it. For Bitcoin no block is ever final by the rules of the network, so the number of blocks is a decision of the bank about its risk.

### Repeated messages

A network can deliver a message twice, and a payment must be credited once. The inbox of `incoming-payments` does not help here, because it recognises a repeated event of `gateway` and not a repeated message of a network, which would become a second event with a new `transfer_id`.

Each module therefore gives a message an identity within its network, and a unique constraint over the tenant, the network and this identity refuses the second one. For SEPA the identity consists of the sending bank, its reference of the transaction and the settlement date. The rulebook does not promise that the reference alone is unique. For SWIFT it is the UETR, a UUID that stays the same along the whole chain of banks. For a ledger it is the transaction with the position of the transfer in it, because one transaction can hold several transfers.

Two messages with the same identity and a different payment are not a repetition. The second one is stored, publishes no event and is shown to an operator.

## Returning a payment

`incoming-payments` asks for a return with the event `IncomingPaymentCreditRejected`. `gateway` consumes it, finds the network by the `payment_id`, which equals its own `transfer_id`, and passes the original message and the reason to the module of that network. The module builds the return message and translates the reason into the code of the network. A SEPA return names the original reference, carries the original amount and takes the same path as the payment. It has to be sent within three banking business days after settlement.

Sending cannot be part of a database transaction, so `gateway` first stores the return with its `return_id` and then sends it. An attempt that is repeated after a failure uses the same `return_id`, so both sides can recognise the repetition. `ReturnMessageSent` is published when the network has accepted the return.

A ledger has no return message. A return there is a new transfer that the bank signs and pays the fee for, and the address of the sender often belongs to an exchange that cannot assign it to its customer. The open points name this case.

## The common format

`transfer.v1.IncomingTransfer` in `proto/transfer/v1/transfer.proto` is the only form in which a transfer leaves `gateway`. It has the same fields for every network, so the services behind the gateway contain no rule for one of them. It does not try to hold everything that a network can state, and nothing is lost by this, because the original message stays in `gateway`.

The networks differ in what they state, and the format admits these differences in six places.

| Content | Form |
| --- | --- |
| Amount | An integer of up to 78 digits with the number of its decimals, because the amount of a token can exceed 64 bits |
| Asset | Either a currency of ISO 4217 or a token under the name that its network uses |
| Account | An IBAN, another account number or the address of a ledger |
| Sender | Optional, and so are its name and its account. A ledger states no name, a Bitcoin transaction can have several senders, and SWIFT forbids the name of a party that it identifies by a BIC. |
| Identifiers of a party | A BIC, an LEI and up to ten others with their scheme and issuer, such as the number of a passport or a tax number. All of them are optional. |
| Banks and providers of crypto services | Identified by a BIC, an LEI, a clearing code or a name |

Only the network, its reference, the amount, the date of settlement and the account of the receiver are required. A field that the network did not state is missing, and a service that needs it has to decide what its absence means. `screening` is the first of them, because a transfer without the name of the sender cannot be compared with a list of names. When the sender has a BIC or an LEI instead, `screening` has to look up the name in the directory of that identifier before it compares.

`incoming-payments` uses the `transfer_id` of the event as its `payment_id`, so a payment has one identifier in all services. It stores the transfer in the encrypted column `transfer` and the units of the amount in a column of their own, because the two have different data classes.

The message describes incoming transfers only. An outgoing transfer has other rules: its sender is a customer of the bank and always known, its reference in the network does not exist before it is sent, and its date is the day on which the customer wants it executed. It gets a message of its own when the service that sends payments is designed. Both messages use `Amount`, `Party`, `Account`, `Institution` and `Address`, so the limits of these parts follow from the longest value that a network can deliver. A network that accepts less for an outgoing transfer has its limit checked in its module.

Two things that networks state have no field, which are the charges and the amount before an exchange of currency. `booking` and the statement of the customer are likely to need them. A new optional field is a compatible change of the contract and is added when a service uses it.

### The lengths of the fields

The limits of `transfer.v1` admit the longest value that a network can deliver, because `gateway` never shortens one. They were compared with the SEPA Credit Transfer Inter-PSP Implementation Guidelines of 2025, document EPC115-06, with the CBPR+ usage guideline of SWIFT for `pacs.008.001.08` in the release of 2025, and with the published formats of the ledgers. The table shows the longest values in characters.

| Field | SEPA | SWIFT | Ledger | Limit |
| --- | --- | --- | --- | --- |
| Name of a party | 70 | 140 | None | 140 |
| `network_reference` | 35 | 36, the UETR | 255 on Canton, and the position in the transaction | 300 |
| `end_to_end_id` | 35 | 35 | None | 35 |
| `receiver_reference` | 35 | 35 | None | 35 |
| `remittance_info` | 140 | 140 | Not stated | 500 |
| IBAN | 34 | 34 | None | 34 |
| Other account number | Not allowed | 34 | None | 34 |
| `ledger_address` | None | None | 255 on Canton, 128 in CAIP-10 | 255 |
| `clearing_code` | Not allowed | 33 | None | 40 |
| Town | 35 | 35 | None | 140 |
| Street | 70 | 70 | None | 140 |
| Post code, building number | 16 | 16 | None | 16 |
| `unstructured` | 586 | 586 | None | 1000 |
| Other identifier of a party, its issuer | 35 | 35 | None | 35 |
| Scheme of the identifier | 35 | 4 | None | 35 |

The value for `unstructured` is the sum of the nine parts of an address that have no field, two address lines and the line breaks between them. The clearing code consists of the code of the clearing system with up to 5 characters and the code of the bank with up to 28, for which ISO 20022 itself allows 35.

SWIFT permits a transfer without the account of the receiver, and the contract requires one. `gateway` stores such a transfer with the reason and publishes no event, because nobody can credit it without a decision of a person.

## Urgent payments

A payment is urgent when its network demands an answer within seconds. SEPA Instant is such a network. The bank of the creditor has to make the amount available and confirm it within ten seconds after the bank of the debtor received the order. The path through the broker does not fit, because it acknowledges a message before anything is decided, and the result follows at an unknown time. `gateway` therefore calls `incoming-payments` over gRPC and waits for its decision.

The module decides which path a payment takes, and a payment takes one path only. `gateway` publishes no `IncomingTransferReceived` for an urgent payment, because `incoming-payments` would then receive it twice. Other services learn of the payment from the events of `incoming-payments`, which reach them through the broker as always.

### The two calls

The credit has to wait until the network has confirmed the answer of the bank. A positive answer that arrives too late counts as a rejection, and a bank that has already credited the amount would then have paid out money that it does not receive. The decision and the credit are therefore two calls.

```
network          gateway                     incoming-payments        screening, booking
   | -- payment --> | stores the message
   |                | -- decide ------------------> | -- check, prepare --> |
   |                | <-- accepted or rejected ---- | <-------------------- |
   | <-- answer --- | stores the answer
   | -- result ---> | stores the result
   |                | -- complete ----------------> | -- credit or drop --> |
```

1. **Decide.** `incoming-payments` stores the payment, asks `screening` whether it may be credited and asks `booking` to prepare the credit. A prepared credit shows that the account can take the amount, and the customer does not see it yet. The answer is "accepted", or "rejected" with a reason.
2. **Complete.** `gateway` passes on the result of the network. `booking` makes the amount available when the network has confirmed the positive answer, and drops the prepared credit in every other case.

`incoming-payments` calls `screening` and `booking` over gRPC as well, because the path is only as fast as its slowest part. Both calls of the path lead to the same aggregate, events and audit records as the path through the broker.

A payment that a person would have to review is rejected, because no person decides within the limit. The regulation also forbids checking the two parties against the targeted financial sanctions of the EU during the execution, and demands a check of all customers at least once a day in its place. Other duties to check a payment remain.

### Failures

Every step can fail while the time runs, and both banks have to end with the same result. Five rules ensure this.

- **The answer is stored before it is sent.** `gateway` decides once for each payment. It repeats the stored answer after a restart and when the network delivers the payment again.
- **No answer in time is a rejection.** `gateway` sets a deadline for the first call that leaves enough time for its own answer. When the deadline passes or a service cannot be reached, it stores and sends a rejection, and a decision that arrives later changes nothing. The payment does not move to the path through the broker.
- **Both calls can be repeated.** The `payment_id` is their idempotency key, so a repeated call returns the first result and changes nothing.
- **Every payment is completed.** `gateway` repeats the second call until it is answered, also after a rejection, so that no prepared credit remains. A completion can overtake a decision that is still on its way. `incoming-payments` then records the payment as ended, and the late call is rejected.
- **An unknown result stays unknown.** When the network confirms nothing after a positive answer, the credit stays prepared, and `gateway` asks the network for the state of the payment. It never assumes a result, and an alert calls an operator when the state lasts.

The order of the answer, the confirmation and the credit follows the Instant Payments Interoperability Framework 2.0 of EACHA, the association of European clearing houses. It dates from 2016 and states limits of that time, so the limits and messages have to be taken from the present SEPA Instant rulebook before the module is written.

### What the path needs

The path cannot be built with the first version of the framework, and three things are missing.

- **Commands.** Both calls change state, so they need the option `command` and the idempotency key, which `docs/14-rpc-package.md` of the framework leaves to a later version.
- **Contracts.** `incoming-payments`, `screening` and `booking` each need the methods of the path. The events of `incoming-payments` need two more states, which are a payment that waits for the result of the network and one that was rejected.
- **A budget of time.** The ten seconds include the way through the network and the bank of the debtor, so less remains for the services. The deadline of each call follows from the rulebook and from a measurement.

## Decisions

| Decision | Choice |
| --- | --- |
| Service towards the bank | One, `gateway`, for all networks |
| Network | One module each, a Go package of `gateway` at first |
| Place of the conversion | In the module of the network |
| Published format | `transfer.v1.IncomingTransfer` for every network |
| Outgoing transfers | A message of their own, with the shared parts of `transfer.v1` |
| Moment of publication | When the network can no longer take the transfer back |
| Identifier of a payment | The `transfer_id` that `gateway` creates |
| Original message | Stored encrypted and unchanged in `gateway` |
| Acknowledgement to the network | After the payment is stored |
| Urgent payment | Two calls over gRPC, one that decides and one that completes, and no event of `gateway` |
| Credit of an urgent payment | After the network has confirmed the positive answer |
| Urgent payment without a decision in time | Rejected |
| Repeated message | Recognised by an identity that the module defines |
| Message that cannot be converted | Stored with the reason, without an event |

A gateway for each network that publishes events of its own was the alternative. It saves the common part, but each network would then add its own events to `incoming-payments` and `screening`, and both would have to know every network.

## Open points

- **The limits of SEPA Instant.** The present rulebook has not been read, and the deadlines of the urgent path depend on it.
- **The process that holds the connection.** The five roles of a service have none that keeps a connection to a network or accepts its files.
- **The certificates of the networks.** A network prescribes the certificates and algorithms of its connection, and these can contradict the cryptography rules of Kontor. A Kontor service refuses every connection without a post-quantum key exchange, and the setting applies to its whole process. A network that offers no such key exchange therefore needs a separate process for its connection and a recorded exception.
- **Messages without an event.** The operator interface shows consumed events only, so it does not show a message that could not be converted.
- **Returns on a ledger.** The bank has to decide to which address it returns a transfer and who pays the fee, or that it keeps the transfer until the sender is known.
- **The present SWIFT guideline.** The lengths were compared with the CBPR+ guideline for the release of 2025, because the one for 2026 is not public. The comparison has to be repeated with it before an environment keeps events, because a limit cannot change afterwards.
- **Networks that were not compared.** The guidelines of T2 and of SEPA Instant have not been read.
- **The birth of a person and the address of a bank.** SEPA and SWIFT can identify a person by the date and place of birth, and SWIFT identifies a bank without a BIC by its name and address. The format has no field for either. New optional fields can hold them when `screening` is designed.
- **Structured remittance information.** A bank can agree to receive it, with up to 9,000 characters over SWIFT and up to 999 entries of 280 characters over SEPA. It needs a field of its own, which is added when a bank makes such an agreement.
- **Outgoing payments.** The document covers returns and no payment that a customer of the bank sends. Their message, their events and the service that creates them are not designed.
