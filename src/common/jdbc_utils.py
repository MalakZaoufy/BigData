"""Utilitaires JDBC partagés (DDL idempotents sur Postgres)."""


def execute_ddl(spark, url, props, statements):
    """Exécute des DDL idempotents (IF NOT EXISTS) sur Postgres ; la connexion est toujours fermée."""
    conn = spark._jvm.java.sql.DriverManager.getConnection(url, props["user"], props["password"])
    try:
        st = conn.createStatement()
        try:
            for ddl in statements:
                st.execute(ddl)
        finally:
            st.close()
    finally:
        conn.close()


def execute_transaction(spark, url, props, statements):
    """Exécute plusieurs instructions dans UNE transaction : tout est validé ensemble ou rien (rollback en cas d'erreur)."""
    conn = spark._jvm.java.sql.DriverManager.getConnection(url, props["user"], props["password"])
    try:
        conn.setAutoCommit(False)
        try:
            st = conn.createStatement()
            try:
                for sql in statements:
                    st.execute(sql)
            finally:
                st.close()
            conn.commit()
        except Exception:
            conn.rollback()
            raise
    finally:
        conn.close()
