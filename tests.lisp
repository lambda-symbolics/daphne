(in-package #:daphne)

(defvar *test-checks* 0
  "The number of assertions the current test run has checked.")

(defun check (value &optional (message "Daphne assertion failed"))
  "Record one executable assertion."
  (incf *test-checks*)
  (unless value (error "~A" message)))

(defun check-error (type thunk)
  "Assert THUNK signals exactly the requested condition family."
  (let ((condition (handler-case (progn (funcall thunk) nil) (error (value) value))))
    (check (typep condition type) (format nil "Expected ~A, got ~S" type condition))
    condition))

(defun call-with-bytes (bytes function)
  "Call FUNCTION on a temporary binary stream containing BYTES."
  (uiop:with-temporary-file (:stream stream :direction :io :element-type '(unsigned-byte 8))
    (write-sequence bytes stream) (finish-output stream) (file-position stream 0)
    (funcall function stream)))

(defun header-bytes (header &optional (body "{}"))
  "Encode HEADER with explicit CRLF and BODY."
  (babel:string-to-octets (concatenate 'string header (format nil "~C~C~C~C" #\Return #\Newline #\Return #\Newline) body)
                          :encoding :utf-8))

(defun test-framing ()
  "Exercise byte lengths, multiple frames and strict bounded parsing."
  (uiop:with-temporary-file (:stream stream :direction :io :element-type '(unsigned-byte 8))
    (write-frame stream (json-object "text" "λ 😀"))
    (write-frame stream (json-object "second" t))
    (file-position stream 0)
    (check (equal "λ 😀" (json-get (read-frame stream) "text")))
    (check (json-get (read-frame stream) "second"))
    (check (null (read-frame stream))))
  (dolist (bytes (list (header-bytes "Content-Length: nope")
                      (header-bytes "Content-Length: -1")
                      (header-bytes "Other: 2")
                      (header-bytes (format nil "Content-Length: 2~C~CContent-Length: 2" #\Return #\Newline))
                      (header-bytes (format nil "Content-Length: 2~COther: nope" #\Newline))
                      (header-bytes "Content-Length: 4")
                      (header-bytes "Content-Length: 1" "[")
                      (header-bytes "Content-Length: 2" "[]")
                      #(67 111 110)
                      (concatenate '(vector (unsigned-byte 8))
                                   (header-bytes "Content-Length: 1" "") #(255))))
    (call-with-bytes bytes (lambda (stream) (check-error 'dap-protocol-error (lambda () (read-frame stream))))))
  (call-with-bytes (header-bytes "Content-Length: 100000000000")
                  (lambda (stream) (check-error 'dap-limit-error (lambda () (read-frame stream :max-body 16)))))
  (call-with-bytes (header-bytes "Content-Length: 2")
                  (lambda (stream) (check-error 'dap-limit-error (lambda () (read-frame stream :max-header 3)))))
  (uiop:with-temporary-file (:stream stream :direction :io :element-type '(unsigned-byte 8))
    (check-error 'dap-limit-error (lambda () (write-frame stream (json-object "text" "long") :max-body 1)))))

(defun fixture-session (&rest options)
  "Start a fresh actual adapter process with dependencies from test setup."
  (let* ((root  (asdf:system-source-directory "daphne"))
         (setup (or (uiop:getenv "DAPHNE_TEST_SETUP")
                    (namestring (merge-pathnames "../../.qlot/setup.lisp" root)))))
    (multiple-value-bind (program arguments) (daphne/test-support:fixture-command setup)
      (apply #'start-adapter program arguments options))))

(defun test-close-during-initialize ()
  "Close after receipt but before the initializing caller observes its response."
  (dolist (failure (list nil (make-condition 'dap-transport-error :message "EOF")))
    (multiple-value-bind (session transport) (fixture-session)
      (let ((first t))
        (flet ((close-after-response ()
                 (unless first
                   (loop repeat 1000
                         until (bt:with-lock-held ((session-lock session))
                                 (let ((entry (gethash 1 (session-pending session))))
                                   (and entry (pending-response entry))))
                         do (sleep 0.005))
                   (session-close session failure))
                 (setf first nil)))
          (unwind-protect
               (progn
                 (check (json-get (session-initialize session :cancel-p #'close-after-response)
                                  "supportsConfigurationDoneRequest"))
                 (check (eq (session-state session) (if failure :failed :closed)))
                 (check-error (if failure 'dap-transport-error 'dap-state-error)
                              (lambda () (session-request session "echo" (json-object))))
                 (session-close session)
                 (check (eq failure (session-failure session)))
                 (check (not (sb-ext:process-alive-p (adapter-process transport)))))
            (session-close session)))))))

(defun test-lifecycle ()
  "Exercise launch and attach, configuration ordering and every semantic operation."
  (dolist (mode '(:launch :attach))
    (multiple-value-bind (session transport) (fixture-session :stderr-limit 128)
      (unwind-protect
           (progn
             (check (eq :new (session-state session)))
             (check-error 'dap-state-error (lambda () (session-threads session)))
             (check-error 'dap-state-error (lambda () (session-start session :launch (json-object))))
             (check (json-get (session-initialize session) "supportsConfigurationDoneRequest"))
             (check (eq :initialized (session-state session)))
             (check-error 'dap-state-error (lambda () (session-initialize session)))
             (check-error 'dap-limit-error (lambda () (session-start session mode (json-object) :timeout 0)))
             (check (eq :initialized (session-state session)))
             (let ((configured nil))
               (session-start session mode (json-object "program" "fixture")
                              :configure (lambda (value)
                                           (check (eq session value))
                                           (setf configured t)
                                           (let ((body (session-set-breakpoints value (json-object "path" "/fixture.lisp")
                                                                                (vector (json-object "line" 3)))))
                                             (check (json-get (aref (json-get body "breakpoints") 0) "verified")))))
               (check configured))
             (check (eq :stopped (session-state session)))
             (check (equal "stopped" (json-get (session-wait-event session "stopped" :timeout 0.1) "event")))
             (check-error 'dap-state-error (lambda () (session-pause session 1)))
             (check-error 'dap-limit-error (lambda () (session-stack-trace session 1 :levels 0)))
             (check-error 'dap-limit-error (lambda () (session-variables session 4 :count 10001)))
             (check-error 'dap-protocol-error (lambda () (session-scopes session -1)))
             (check-error 'dap-protocol-error (lambda () (session-step session 1 :invalid)))
             (check (= 128 (length (adapter-stderr transport))))
             (check (= 1 (length (json-get (session-threads session) "threads"))))
             (check (= 1 (json-get (session-stack-trace session 1 :levels 2) "totalFrames")))
             (check (= 4 (json-get (aref (json-get (session-scopes session 2) "scopes") 0) "variablesReference")))
             (check (equal "42" (json-get (aref (json-get (session-variables session 4) "variables") 0) "value")))
             (check (equal "λ:42" (json-get (session-evaluate session "answer" :frame-id 2) "result")))
             (session-continue session 1)
             (check (eq :running (session-state session)))
             (session-pause session 1)
             (check (eq :stopped (session-state session)))
             (dolist (kind '(:in :over :out)) (session-step session 1 kind))
             (session-request session "reverse" (json-object))
             (check (find "continued" (session-events session)
                          :test #'equal
                          :key  (lambda (event) (json-get event "event"))))
             (session-terminate session :disconnect (eq mode :attach))
             (check (eq :closed (session-state session)))
             (check (not (sb-ext:process-alive-p (adapter-process transport))))
             (check-error 'dap-state-error (lambda () (session-threads session))))
        (session-close session)
        (session-close session)))))

(defun test-correlation ()
  "Concurrent requests receive out-of-order responses, with no cross-talk."
  (multiple-value-bind (session transport) (fixture-session)
    (declare (ignore transport))
    (unwind-protect
         (let ((first nil) (second nil) (failure nil))
           (let ((thread (bt:make-thread
                          (lambda ()
                            (handler-case
                                (setf first (session-request session "reorder" (json-object "id" 1)))
                              (error (cause) (setf failure cause)))))))
             (setf second (session-request session "reorder" (json-object "id" 2)))
             (bt:join-thread thread)
             (check (null failure))
             (check (= 1 (json-get first "id")))
             (check (= 2 (json-get second "id"))))
           (let ((failure (check-error 'dap-request-error (lambda () (session-request session "reject" (json-object))))))
             (check (equal "reject" (json-get (dap-request-error-response failure) "command"))))
           ;; Release the launch response only after the callback has unwound.
           (let ((release-p nil))
             (flet ((reject (event)
                      (declare (ignore event))
                      (unwind-protect (session-request session "reject" (json-object))
                        (setf release-p t)))

                    (release ()
                      (when release-p
                        (setf release-p nil)
                        (session-request session "configurationDone" (json-object)))
                      nil))
               (let ((failure (check-error 'dap-request-error
                                           (lambda ()
                                             (session-request session "launch" (json-object)
                                                              :on-event #'reject :cancel-p #'release)))))
                 (check (equal "reject" (json-get (dap-request-error-response failure) "command")))
                 (check (not release-p))
                 (check (equal "stopped" (json-get (session-wait-event session "stopped") "event"))))))
           (check (= 3 (json-get (session-request session "echo" (json-object "id" 3)) "id"))))
      (session-close session))))

(defun test-failures ()
  "Actual process failures and cancellation close and reap the owned adapter."
  (multiple-value-bind (session transport) (fixture-session)
    (declare (ignore transport))
    (unwind-protect
         (progn
           (session-initialize session)
           (check-error 'dap-request-error
                        (lambda ()
                          (session-start session :launch (json-object) :timeout 2
                                         :configure (lambda (value) (session-request value "reject" (json-object))))))
           (check (eq :failed (session-state session))))
      (session-close session)))
  (dolist (case '(("bad-frame" dap-protocol-error) ("wrong-correlation" dap-protocol-error)
                  ("wrong-command" dap-protocol-error) ("eof" dap-transport-error)
                  ("hang" dap-timeout)))
    (multiple-value-bind (session transport) (fixture-session)
      (unwind-protect
           (progn
             (session-initialize session)
             (check-error (second case)
                          (lambda () (session-request session (first case) (json-object) :timeout 2)))
             (check (eq :failed (session-state session)))
             (check (not (sb-ext:process-alive-p (adapter-process transport)))))
        (session-close session))))
  (multiple-value-bind (session transport) (fixture-session)
    (session-initialize session)
    (let ((calls 0))
      (check-error 'dap-cancelled
                   (lambda () (session-request session "hang" (json-object)
                                               :cancel-p (lambda () (> (incf calls) 20)))))
      (check (not (sb-ext:process-alive-p (adapter-process transport))))))
  (multiple-value-bind (session transport) (fixture-session :max-events 2)
    (session-initialize session)
    (check-error 'dap-limit-error (lambda () (session-request session "flood" (json-object))))
    (check (not (sb-ext:process-alive-p (adapter-process transport)))))
  (multiple-value-bind (session transport) (fixture-session)
    (session-initialize session)
    (check-error 'dap-timeout (lambda () (session-wait-event session "absent" :timeout 0.1)))
    (check (not (sb-ext:process-alive-p (adapter-process transport)))))
  (check-error 'dap-transport-error (lambda () (start-adapter "/nonexistent/daphne-adapter" nil)))
  (check-error 'dap-limit-error (lambda () (fixture-session :max-pending 0))))

(defun test-adversarial ()
  "Bound blocked writes, preserve events, reject duplicates and enforce admission."
  (multiple-value-bind (session transport) (fixture-session)
    (unwind-protect
         (progn
           (session-initialize session)
           (check (equal "λ😀" (json-get (session-request session "fragmented" (json-object)) "text")))
           (session-request session "events" (json-object))
           (check (= 2 (json-get (json-get (session-wait-event session "custom") "body") "ordinal")))
           (check (equal '(1 3) (mapcar (lambda (event) (json-get (json-get event "body") "ordinal"))
                                      (session-events session :name "output"))))
           (check (null (session-events session)))
           (session-request session "stop-reading" (json-object))
           (let ((start (get-internal-real-time)))
             (check-error 'dap-timeout
                          (lambda () (session-request session "echo"
                                                      (json-object "text" (make-string 262144 :initial-element #\x))
                                                      :timeout 0.2)))
             (check (< (/ (- (get-internal-real-time) start) internal-time-units-per-second) 2)))
           (check (not (sb-ext:process-alive-p (adapter-process transport)))))
      (session-close session)))
  (multiple-value-bind (session transport) (fixture-session)
    (unwind-protect
         (progn
           (session-initialize session)
           (handler-case (session-request session "duplicate" (json-object))
             (dap-protocol-error () nil))
           (loop repeat 200 until (eq :failed (session-state session)) do (sleep 0.005))
           (session-close session)
           (check (typep (session-failure session) 'dap-protocol-error))
           (check (not (sb-ext:process-alive-p (adapter-process transport)))))
      (session-close session)))
  (multiple-value-bind (session transport) (fixture-session)
    (unwind-protect
         (progn
           (session-initialize session)
           ;; Hold the waiter until reader EOF cleanup completes, deterministically.
           (let ((first t))
             (check (json-get (session-request session "reply-eof" (json-object)
                                              :cancel-p (lambda ()
                                                          (unless first (sleep 0.05))
                                                          (setf first nil) nil))
                              "complete")))
           (session-close session)
           (check (not (sb-ext:process-alive-p (adapter-process transport)))))
      (session-close session)))
  (multiple-value-bind (session transport) (fixture-session :max-pending 1)
    (let ((ready nil) (failure nil) (calls 0) (thread nil))
      (unwind-protect
           (progn
             (session-initialize session)
             (setf thread
                   (bt:make-thread
                    (lambda ()
                      (handler-case
                          (session-request session "hang" (json-object)
                                           :cancel-p (lambda ()
                                                       (when (> (incf calls) 1) (setf ready t)) nil))
                        (error (cause) (setf failure cause))))))
             (loop repeat 200 until ready do (sleep 0.005))
             (check ready)
             (check-error 'dap-limit-error (lambda () (session-request session "echo" (json-object))))
             (check (eq :initialized (session-state session)))
             (session-close session)
             (bt:join-thread thread)
             (check (typep failure 'dap-state-error))
             (check (not (sb-ext:process-alive-p (adapter-process transport)))))
        (session-close session)
        (when (and thread (bt:thread-alive-p thread)) (bt:join-thread thread))))))

(defun test-event-queue ()
  "Exercise interleaved arrivals, selective removals and reuse after draining."
  (let ((session (make-instance 'session :max-events 4)))
    (flet ((enqueue (seq name)
             (session--receive session (json-object "type" "event" "seq" seq "event" name)))

           (drain (&optional name)
             (mapcar (lambda (event) (json-get event "seq")) (session-events session :name name))))
      (enqueue 1 "custom") (enqueue 2 "output") (enqueue 3 "custom") (enqueue 4 "custom")
      (check-error 'dap-limit-error (lambda () (enqueue 5 "output")))
      (check (equal '(1 3 4) (drain "custom")))
      (enqueue 5 "custom")
      (check (= 5 (json-get (session-wait-event session "custom") "seq")))
      (enqueue 6 "output")
      (check (equal '(2 6) (drain)))
      (enqueue 7 "output")
      (check (equal '(7) (drain "output")))
      (enqueue 8 "output")
      (check (= 8 (json-get (first (session-events-page session 1)) "seq")))
      (enqueue 9 "output")
      (session-events-page session 1 :accept (lambda (events remaining)
                                               (declare (ignore events remaining))
                                               (enqueue 10 "custom")))
      (enqueue 11 "output")
      (check (equal '(10 11) (drain))))))

(defun test-event-pages ()
  "Exercise retryable selections, concurrent arrival and selective consumption."
  (multiple-value-bind (session transport) (fixture-session :max-events 6)
    (declare (ignore transport))
    (unwind-protect
         (progn
           (session-initialize session)
           (session-request session "events" (json-object))
           (check-error 'dap-limit-error
                        (lambda ()
                          (session-events-page session 1
                           :accept (lambda (events remaining)
                                     (check (= 1 (length events)))
                                     (check (= 2 remaining))
                                     (session-request session "events" (json-object))
                                     (error 'dap-limit-error :message "rejected")))))
           (multiple-value-bind (events remaining) (session-events-page session 1)
             (check (= 1 (json-get (json-get (first events) "body") "ordinal")))
             (check (= 5 remaining)))
           (check-error 'dap-limit-error
                        (lambda ()
                          (session-wait-event session "custom"
                           :accept (lambda (event)
                                     (declare (ignore event))
                                     (error 'dap-limit-error :message "rejected")))))
           (check (= 2 (json-get (json-get (session-wait-event session "custom") "body") "ordinal")))
           (check (equal '(3 1 2 3)
                         (mapcar (lambda (event) (json-get (json-get event "body") "ordinal"))
                                 (session-events session)))))
      (session-close session))))

(defun test-event-acceptance ()
  "Verify selection accounting and cancellation or timeout during acceptance."
  (multiple-value-bind (session transport) (fixture-session)
    (declare (ignore transport))
    (unwind-protect
         (progn
           (session-initialize session)
           (session-request session "events" (json-object))
           (session-events-page session 2
                                :accept (lambda (events remaining)
                                          (declare (ignore remaining))
                                          (setf (rest events) nil)))
           (check (= 1 (length (session-events session)))))
      (session-close session)))
  (dolist (case '(:cancel :timeout))
    (multiple-value-bind (session transport) (fixture-session)
      (declare (ignore transport))
      (unwind-protect
           (progn
             (session-initialize session)
             (session-request session "events" (json-object))
             (let ((cancelled nil))
               (check-error (if (eq case :cancel) 'dap-cancelled 'dap-timeout)
                            (lambda ()
                              (session-wait-event
                               session "custom"
                               :timeout  0.05
                               :cancel-p (lambda () cancelled)
                               :accept   (lambda (event)
                                           (declare (ignore event))
                                           (if (eq case :cancel)
                                               (setf cancelled t)
                                               (sleep 0.1)))))))
             (check (equal '(1 2 3)
                           (mapcar (lambda (event) (json-get (json-get event "body") "ordinal"))
                                   (session-events session)))))
        (session-close session)))))

(defun run-tests ()
  "Run framing and actual adapter-process tests; return assertion count."
  (let ((*test-checks* 0))
    (test-event-queue)
    (test-close-during-initialize)
    (test-framing) (test-lifecycle) (test-correlation) (test-failures) (test-adversarial)
    (test-event-pages)
    (test-event-acceptance)
    (format t "~&Daphne: ~D assertions passed.~%" *test-checks*)
    *test-checks*))
