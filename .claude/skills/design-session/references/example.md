# Example of one step

This is a filled step for a made-up room booking service on a key-value store. Copy the shape, not the content.

That project's rules file has two hard limits. One transaction holds at most 25 writes. A booking is stored whole or not at all.

## Part 2 of 3. Bookings

A slot is 15 minutes of one room. The building is open for 10 hours a day.

**Requests.** Book a room, cancel a booking, show a room's day, show my bookings. The nightly clean-up job comes in part 3.

**Layout.**

| Key | Fields | Example row |
|---|---|---|
| `slot/{room}/{date}/{time}` | booking id | `slot/R12/2027-03-04/0930` holds `b-5501` |
| `booking/{id}` | user, room, date, start, minutes, state | `booking/b-5501` holds ana, R12, 2027-03-04, 0930, 45, active |
| `user/{user}/{date}/{id}` | none, the key is an index | `user/ana/2027-03-04/b-5501`, with no value |

**Calls.**

| Request | Calls | Atomic |
|---|---|---|
| Book | write `booking/{id}`, the `user/` row and one `slot/` row per slot, each only if absent | one transaction, so one taken slot refuses the whole booking |
| Cancel | read `booking/{id}`, then delete its `slot/` and `user/` rows and set the state to cancelled, only if it is still active | one transaction after the read |
| Room's day | read everything under `slot/R12/2027-03-04/` | one read |
| My bookings | read `user/ana/` from today on, then each `booking/{id}` | not atomic, so a booking cancelled in between is left out |

**Examples.**

| # | State before | Event | Result |
|---|---|---|---|
| 1 | R12 is free on 4 March | Ana books 09:30 for 45 minutes | `b-5501` is stored with slots 0930, 0945 and 1000 |
| 2 | after 1 | Ben books R12 at 10:00 for 30 minutes | refused, because slot 1000 is taken, and nothing is stored |
| 3 | R12 is free on 4 March | Ana and Ben book 09:30 at the same moment | one transaction commits, the other finds slot 0930 taken and stores nothing |
| 4 | after 1, but the reply to Ana was lost | Ana's app sends the request again | refused, because her own booking holds the slots. See problem 2 |
| 5 | after 1 | Ana cancels twice | the first call deletes four rows, the second finds the state cancelled and answers OK |
| 6 | R12 is free on 4 March | the service crashes while it books | all five rows are stored or none is |

**Hot spots and limits.**
- No key is written by many requests at once. Two requests conflict only when they want the same slot.
- A booking writes one row per slot and two more. With 25 writes, the longest booking is 23 slots, which is 5 hours 45 minutes. A whole day needs 42 writes and does not fit.
- Cancelling deletes the `slot/` and `user/` rows. The `booking/` row stays.

**Problems.** 1. A whole-day booking does not fit into one transaction. 2. A repeated request is refused.

**Questions.**

1. How should a whole-day booking fit? This is the riskiest item of the step, so I need an explicit yes. The slot time is part of the stored keys. If the length turns out wrong, every booking has to be rewritten.
   - **30-minute slots (Recommended).** A whole day is 20 slots and 22 writes. Nobody can book 15 or 45 minutes. Adds no code.
   - **Refuse anything over 5 hours 45 minutes.** Keeps 15-minute slots. A guest who needs the whole day makes two bookings, and somebody else can take the second half first. Adds one check.
   - **One row per room and day, with a list of bookings.** Any length takes 3 writes. Two people who book different hours of one room conflict, and one of them has to retry. Adds an overlap check and a retry loop, about 60 lines.
2. What should a repeated request answer?
   - **OK, because the app chooses the booking id (Recommended).** The service finds `b-5501` already stored with the same content. Costs one more read when a booking is refused. Adds about 10 lines.
   - **"Taken", as in example 4.** Costs nothing and adds no code. Ana is told that the room is gone while she holds it.

Splitting a long booking over two transactions is missing from question 1 on purpose. It breaks the second hard limit, so it is never offered.

## The close of the step

Agreed: 30-minute slots, and the app chooses the id. Both are in `docs/design.md`, and in the log as decisions 7 and 8.

Written in without your vote:
- Dates and times are the building's local time.
- Cancelled bookings are kept until part 3 says otherwise.
- Example 1 now books 60 minutes, because 45 can no longer be booked.

## Entries in the decision log

```
**4. Replaced on 2027-01-12 by 7.**
- It said: a booking is one row with a start and an end, and a request reads the room's day to look
  for an overlap.
- Why it went: two requests can both read the day before either one writes, and then both get the room.

**7. Rooms are booked in slots of 30 minutes, with one row per slot.**
- A whole day of 10 hours is 20 slots. A booking writes one row per slot and two more, so the longest
  one takes 22 of the 25 writes in a transaction.
- Reason: a taken slot refuses the booking inside the transaction, and bookings for different hours
  never conflict.
- Rejected: slots of 15 minutes, because a whole day needs 42 writes. One row per room and day, because
  bookings for different hours would conflict.
- Decided on 2027-01-12.
- Amended on 2027-02-03 by 11: the building is now open for 11 hours, so a whole day takes 24 writes.
  It still fits.
```
