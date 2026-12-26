# Peat's guide

How to install Peat and use it. The same pages are on the website at [peat.zabaca.com/docs](https://peat.zabaca.com/docs/).

1. [Install Peat on your cluster](install.md)
2. [How it works](how-it-works.md)
3. [Connecting](connecting.md)
4. [Branches and restore](branches-and-restore.md)
5. [Read replicas](replicas.md)
6. [Throwaway databases](throwaway.md)
7. [Sleep and wake](sleep-and-wake.md)
8. [Resizing a database](resizing.md)
9. [A newer Postgres version](postgres-versions.md)
10. [Upgrading](upgrading.md)
11. [Replacing a compute without a cold start](rollover.md)
12. [Moving the store](moving-the-store.md)
13. [When something is wrong](troubleshooting.md)
14. [Monitoring](monitoring.md)
15. [Removing Peat](removing.md)
16. [The peat command](command.md)
17. [Every setting](settings.md)

The order of this list is the order of the website's sidebar. `settings.md` is written by `bun control/src/api/reference.ts` from the
object kinds; edit the descriptions there, not the page. The full reference, for people working on Peat itself, is
[`control/README.md`](../control/README.md).
