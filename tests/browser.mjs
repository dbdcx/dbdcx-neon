// The SDK runs the component in Web Workers and serves the SQL fixture on a separate origin.
export default ({ run, server, assertEqual }) => {
    const connection = `postgres://demo:demo@db.localtest.me:${new URL(server).port}/main`;
    const neon = sql => run({ name: 'neon', arguments: [sql, connection] });

    describe('Neon SQL over HTTP', () => {
        it('plans and executes through the Neon CORS preflight', async () => {
            const result = await neon('SELECT id, country FROM customers');
            assertEqual(result.columns, ['id', 'country'], 'planned columns');
            assertEqual(result.rows, [['1', 'Austria'], ['2', null]], 'integer, text and NULL');
            assertEqual(result.liveRequests, 0, 'all requests were dropped');
        });

        // WebKit logs HTTP errors to the console. The native tests in query.rs cover error redaction.
        it('keeps the planned columns for an empty result', async () => {
            const result = await neon('SELECT id, country FROM customers WHERE false');
            assertEqual(result.columns, ['id', 'country'], 'planned columns');
            assertEqual(result.rows, [], 'empty result');
            assertEqual(result.liveRequests, 0, 'all requests were dropped');
        });
    });
};
