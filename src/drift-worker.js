'use strict';
// Runs one drift check off the server's event loop.
const { parentPort, workerData } = require('worker_threads');
const { projectJson } = require('./package');
const { replay, compare } = require('./drift');

const project = projectJson(workerData.file);
if (!project || !project.Changes) parentPort.postMessage({ error: 'the snapshot holds no readable project' });
else parentPort.postMessage(compare(project, replay(workerData.ops, { upTo: workerData.upTo, lastN: workerData.lastN })));
