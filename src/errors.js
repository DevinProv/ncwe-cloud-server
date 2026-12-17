'use strict';
// A refusal: HTTP status + the client's error code (CollabProtocol.cs:67-77).
class ApiError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}
module.exports = { ApiError };
