// mongo-init/init-replica.js
// This script initialises the replica set so MongoDB transactions are available.
// It is executed once by the mongo-init container on first startup.

const sleep = (ms) => new Promise(r => setTimeout(r, ms));

async function initReplicaSet() {
  let retries = 20;

  while (retries > 0) {
    try {
      const status = db.adminCommand({ replSetGetStatus: 1 });
      if (status.ok === 1) {
        print('Replica set already initialised.');
        quit(0);
      }
    } catch (e) {
      // not yet initialised
    }

    try {
      const result = db.adminCommand({
        replSetInitiate: {
          _id: 'rs0',
          members: [
            { _id: 0, host: 'mongo1:27017', priority: 2 },
            { _id: 1, host: 'mongo2:27017', priority: 1 },
            { _id: 2, host: 'mongo3:27017', priority: 1 },
          ],
        },
      });

      if (result.ok === 1) {
        print('Replica set initiated successfully.');
        quit(0);
      }
    } catch (e) {
      print('Init attempt failed: ' + e.message + '. Retrying...');
    }

    retries--;
    sleep(3000);
  }

  print('Failed to initiate replica set after multiple attempts.');
  quit(1);
}

initReplicaSet();
