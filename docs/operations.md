# Operations

Run `orbd` on the coordinator: `docker exec orbd orbd …`. `<orb>` is Amp's orb id (`amp-…`) or the
thread id (`T-…`).

## Find out what is wrong

```sh
orbd status              # what is wrong, worst first, each with the next command
orbd orb show <orb>      # one orb: why it does not wake, and what to do
docker logs orbd         # the coordinator
docker logs orbd-agent   # the agent, on its host
```

If an orb does not wake, its host usually has no room. Pause one that you do not need:
`orbd orb pause <orb>`.

## What survives what

| What happens | Files | Running programs |
|---|---|---|
| Sleep, or `docker stop` of the agent | kept | kept |
| Update with another Firecracker, QEMU or guest kernel | kept | lost once |
| Crash or power cut | kept, except the last writes | lost |
| Host lost, with a [store](store.md) | as of the last backup | lost |
| Host lost, without a store | lost | lost |
| Orb deleted | lost | lost |

Work that you pushed with Git is safe in every case.

## Bring a host back

Start it. The agent connects by itself. Until then its orbs wait, and new ones go to other hosts.

If a host or its disk leaves your hands, run `orbd agent remove <host> --force`. Its key works until
then.

## Replace a lost host

If its disk still works, start the agent on that disk in another machine. If not:

1. **Make sure that the host stays off.** An orb must never run twice.
2. Run `orbd agent remove <host> --force`.
3. With a [store](store.md), run `orbd orb restore <orb> --to host-2` for each orb that `orbd status`
   names. If the orb was used after its backup, this is refused. `--lose-changes` accepts that loss.
4. [Add the new host](setup.md#add-a-host) under a new name.

Without a backup, the orbs are gone and their threads cannot go on. Start new threads.

## Replace a lost coordinator

Running orbs go on without it. None starts, wakes or sleeps until it is back.

**With a [copy of its state](#back-up-the-coordinator):** unpack the copy on another machine. Start the
coordinator there, at the same `public_url`. Connect all agents before you do anything else.

**Without a copy:**

1. Make sure that the old coordinator stays off.
2. Start a new one with the same `orbd.yaml`, but without `provider:`. With a store, first put its key
   file in place.
3. For each host, run `orbd join-token <host>` with its old name. Start its agent again with that token.
   It keeps its orbs.
4. For each orb that `orbd status` calls unknown, run `orbd orb locate <orb> --on <host>`.
5. With a store, run `orbd agent confirm-hosts` once all hosts are connected. Then, for orbs of dead
   hosts: `orbd orb restore <orb> --to <host> --old-host-off --lose-changes`.
6. Put `provider:` back and restart the coordinator. **Not earlier:** a message to an orb that is not
   known yet starts an empty one.

## Move an orb

```sh
orbd orb pause <orb>                # only if it runs
orbd orb move <orb> --to host-2
```

If its programs would be lost on the other host, the move is refused. `--lose-processes` accepts that.
Orbs with `/dev/kvm` and orbs on Macs cannot be moved.

## Empty a host

For a reboot or a repair:

1. Run `orbd agent close host-1`. It gets no new orbs, and you see what is on it.
2. Pause what runs: `orbd orb pause <orb>`.
3. Do the work, then run `orbd agent open host-1`.

For good, or before you wipe its disk:

1. Run `orbd agent close host-1`.
2. Move each orb that it lists. If one cannot be moved, push its work, then run `orbd orb delete <orb>`.
3. Run `orbd agent remove host-1`, without `--force`. It refuses while an orb would be lost.
4. Only then wipe the disk.

## Update orbd

[Back up the coordinator](#back-up-the-coordinator) and read the
[release notes](https://github.com/samcm/orbd/releases). Update the coordinator first, then one host
after the other:

```sh
docker pull ghcr.io/samcm/orbd
docker stop orbd && docker rm orbd               # then its `docker run` again
docker stop orbd-agent && docker rm orbd-agent   # then its `docker run` again, without ORBD_JOIN
```

- **Always `docker stop` an agent.** `docker rm -f` and `docker kill` lose the programs of its running
  orbs.
- **Never delete the volumes.**

## Back up the coordinator

Its volume holds the keys that agents trust, the record of where each orb is, and the key to your store.
Copy it after you add a host and before each update. Keep `orbd.yaml` and the tokens with it.

```sh
docker stop orbd
docker run --rm --entrypoint sh -v orbd:/state:ro -v "$PWD:/backup" ghcr.io/samcm/orbd \
  -c 'umask 077; tar czf /backup/orbd-state.tgz -C /state .'
docker start orbd
```

The file holds secrets. To use it, unpack it into an empty volume before the coordinator's first start:

```sh
docker run --rm --entrypoint tar -v orbd:/state -v "$PWD:/backup:ro" ghcr.io/samcm/orbd \
  xzf /backup/orbd-state.tgz -C /state
```

- Never run two coordinators from one copy.
- Never put back an old copy of an agent's volume: its orbs lose what they did since.

## Delete old orbs

**orbd deletes orbs that slept for 30 days, with all work that was not pushed.** To change that, set
`idle_orb_ttl_days`. If you archive a thread, its orb stays until then.

To delete orbs sooner:

```sh
orbd orb list --asleep-days 7
orbd orb delete <orb>            # refused if it was in use in the last hour
```

If you turn on *Idle Orb Cleanup* for the provider in Amp, Amp saves the Git work first.

## Change an orb's type

In the thread's Orb menu, choose
[Change Orb…](https://ampcode.com/docs/orbs/sizes-and-costs#swapping-an-orb). The thread gets a new orb,
and **only Git work moves**. Files that Git ignores, large changes and anything outside the repository
are lost.
