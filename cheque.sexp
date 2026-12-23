(:package                    "daphne"
 :package-definition         "package.lisp"
 :system-definitions         ("daphne.asd")
 ;; The fixture starts in CL-USER to load Daphne before entering its package.
 :package-directories        ("package.lisp"
                              "protocol.lisp"
                              "session.lisp"
                              "process.lisp"
                              "tests.lisp")
 :typed-directories          ()
 :mallet-project-directories ("package.lisp" "protocol.lisp" "session.lisp" "process.lisp"))
