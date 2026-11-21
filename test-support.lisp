(defpackage #:daphne/test-support
  (:documentation "Test support for Daphne adapter fixtures.")
  (:use #:cl)
  (:export #:fixture-command))

(in-package #:daphne/test-support)

(defun fixture-command (setup)
  "Return executable and literal arguments for the Daphne fixture using SETUP."
  (let ((root (asdf:system-source-directory "daphne")))
    (values (namestring sb-ext:*runtime-pathname*)
            (list "--noinform" "--script" (namestring (merge-pathnames "fixture.lisp" root))
                  (namestring (pathname setup)) (namestring (merge-pathnames "daphne.asd" root))))))
