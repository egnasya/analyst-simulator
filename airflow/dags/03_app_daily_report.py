import telegram
import matplotlib.pyplot as plt
import seaborn as sns
import io
import pandas as pd
import pandahouse as ph
from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
import matplotlib.dates as mdates
from textwrap import dedent


# получение доступа к боту
my_token = ''
bot = telegram.Bot(token=my_token)


# подключение к Clickhouse
connection = {
    'host': 'http://clickhouse.lab.karpov.courses:8123',
    'password': '',
    'user': 'student',
    'database': 'simulator_20261020'
}


# параметры DAG
default_args = {
    'owner': 'a.egorova',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2026, 11, 26),
}

# Интервал запуска DAG
schedule_interval = '0 08 * * *'


# создание DAG с автоматической отправки ежедневного отчета в телеграм
@dag(default_args=default_args, schedule_interval=schedule_interval, catchup=False)
def app_daily_report_egorova():
    
    @task()
    def send_daily_report():
        # получение дат из контекста Airflow
        context = get_current_context()
        report_date = context['data_interval_end'].date() - timedelta(days=1)
        prev_date = report_date - timedelta(days=1)
        week_ago_date = report_date - timedelta(days=7)
        
        # получение необходимых данных
        q = """
        SELECT
            toDate(time) AS date,
            COUNT(DISTINCT user_id) AS active_users,
            SUM(action='like') AS likes,
            SUM(action='view') AS views,
            ROUND(COUNTIf(action = 'like') / nullIf(countIf(action = 'view'), 0) * 100, 2) AS ctr
        FROM {db}.feed_actions
        WHERE toDate(time) BETWEEN toDate('{report_date}') - 7 AND toDate('{report_date}')
        GROUP BY toDate(time)
        """.format(report_date=report_date, db=connection['database'])

        feed_activity = ph.read_clickhouse(q, connection=connection)

        q = """
        SELECT
            toDate(time) AS date,
            COUNT(DISTINCT user_id) AS active_users,
            COUNT(*) AS messages
        FROM {db}.message_actions
        WHERE toDate(time) BETWEEN toDate('{report_date}') - 7 AND toDate('{report_date}')
        GROUP BY toDate(time)
        """.format(report_date=report_date, db=connection['database'])

        messenger_activity = ph.read_clickhouse(q, connection=connection)

        q = """
        SELECT
            date,
            COUNT(user_id) AS active_users
        FROM (
            SELECT
                toDate(time) AS date,
                user_id
            FROM {db}.feed_actions

            UNION DISTINCT

            SELECT
                toDate(time) AS date,
                user_id
            FROM {db}.message_actions
        )
        WHERE date BETWEEN toDate('{report_date}') - 7 AND toDate('{report_date}')
        GROUP BY date
        """.format(report_date=report_date, db=connection['database'])

        app_activity = ph.read_clickhouse(q, connection=connection)

        q = """
        SELECT
            first_using AS first_using_date,
            COUNT(user_id) AS new_users,
            source
        FROM (
            SELECT 
                user_id,
                multiIf(first_using_messenger = toDate(0), first_using_feed, 
                    first_using_feed = toDate(0), first_using_messenger, 
                    first_using_feed < first_using_messenger, first_using_feed, first_using_messenger) AS first_using,
                if(f.source = '', m.source, f.source) AS source
            FROM (SELECT user_id, toDate(MIN(time)) AS first_using_feed, source FROM {db}.feed_actions GROUP BY user_id, source) f
                FULL OUTER JOIN (SELECT user_id, toDate(MIN(time)) AS first_using_messenger, source FROM {db}.message_actions GROUP BY user_id, source) m USING(user_id)
        ) nu
        GROUP BY first_using_date, source
        """

        new_users = ph.read_clickhouse(q, connection=connection)

        q = """
        SELECT
            date,
            COUNT(user_id) AS active_users,
            'both_services' AS service
        FROM (
            SELECT
                toDate(time) AS date,
                user_id
            FROM {db}.feed_actions

            INTERSECT DISTINCT 

            SELECT
                toDate(time) AS date,
                user_id
            FROM {db}.message_actions
        )
        WHERE date = toDate('{report_date}')
        GROUP BY date

        UNION ALL

        SELECT
            date,
            COUNT(user_id) AS active_users,
            'feed' AS service
        FROM (
            SELECT
                toDate(time) AS date,
                user_id
            FROM {db}.feed_actions

            EXCEPT DISTINCT

            SELECT
                toDate(time) AS date,
                user_id
            FROM {db}.message_actions
        )
        WHERE date = toDate('{report_date}')
        GROUP BY date

        UNION ALL

        SELECT
            date,
            COUNT(user_id) AS active_users,
            'messenger' AS service
        FROM (
            SELECT
                toDate(time) AS date,
                user_id
            FROM {db}.message_actions

            EXCEPT DISTINCT

            SELECT
                toDate(time) AS date,
                user_id
            FROM {db}.feed_actions
        )
        WHERE date = toDate('{report_date}')
        GROUP BY date
        """.format(report_date=report_date, db=connection['database'])

        audience_intersection = ph.read_clickhouse(q, connection=connection)
        
        q = """
        WITH new_users AS (
            SELECT 
                user_id,
                multiIf(first_using_messenger = toDate(0), first_using_feed, 
                    first_using_feed = toDate(0), first_using_messenger, 
                    first_using_feed < first_using_messenger, first_using_feed, first_using_messenger) AS first_using_date
            FROM (SELECT user_id, toDate(MIN(time)) AS first_using_feed FROM {db}.feed_actions GROUP BY user_id) f
                FULL OUTER JOIN (SELECT user_id, toDate(MIN(time)) AS first_using_messenger FROM {db}.message_actions GROUP BY user_id) m USING(user_id)
            WHERE multiIf(first_using_messenger = toDate(0), first_using_feed, 
                    first_using_feed = toDate(0), first_using_messenger, 
                    first_using_feed < first_using_messenger, first_using_feed, first_using_messenger) = toDate('{report_date}') - 1
        ),
        users_per_date AS (
            SELECT 
                user_id,
                date
            FROM (SELECT DISTINCT user_id, toDate(time) AS date FROM {db}.feed_actions) f
                FULL OUTER JOIN (SELECT DISTINCT user_id, toDate(time) AS date FROM {db}.message_actions) m USING(user_id, date)
            WHERE date = toDate('{report_date}')
        )

        SELECT
            first_using_date,
            COUNT(user_id) AS new_users,
            countIf(user_id IN (SELECT user_id FROM users_per_date)) AS returned_users,
            countIf(user_id IN (SELECT user_id FROM users_per_date)) / COUNT(user_id) * 100.0 AS r1
        FROM new_users
        GROUP BY first_using_date
        """.format(report_date=report_date, db=connection['database'])

        retention_tab = ph.read_clickhouse(q, connection=connection)
        
        # приведение дат к datetime.date
        feed_activity['date'] = pd.to_datetime(feed_activity['date']).dt.date
        messenger_activity['date'] = pd.to_datetime(messenger_activity['date']).dt.date
        app_activity['date'] = pd.to_datetime(app_activity['date']).dt.date

        new_users['first_using_date'] = pd.to_datetime(new_users['first_using_date']).dt.date

        # рассчет необходимых метрик
        feed_dau_yesterday = feed_activity.loc[feed_activity['date'] == report_date].iloc[0]['active_users']
        feed_views_yesterday = feed_activity.loc[feed_activity['date'] == report_date].iloc[0]['views']
        feed_likes_yesterday = feed_activity.loc[feed_activity['date'] == report_date].iloc[0]['likes']
        feed_ctr_yesterday =  feed_activity.loc[feed_activity['date'] == report_date].iloc[0]['ctr']

        feed_dau_prev = feed_activity.loc[feed_activity['date'] == prev_date].iloc[0]['active_users']
        feed_views_prev = feed_activity.loc[feed_activity['date'] == prev_date].iloc[0]['views']
        feed_likes_prev = feed_activity.loc[feed_activity['date'] == prev_date].iloc[0]['likes']
        feed_ctr_prev = feed_activity.loc[feed_activity['date'] == prev_date].iloc[0]['ctr']

        messenger_dau_yesterday = messenger_activity.loc[messenger_activity['date'] == report_date].iloc[0]['active_users']
        messenger_messages_yesterday = messenger_activity.loc[messenger_activity['date'] == report_date].iloc[0]['messages']

        messenger_dau_prev = messenger_activity.loc[messenger_activity['date'] == prev_date].iloc[0]['active_users']
        messenger_messages_prev = messenger_activity.loc[messenger_activity['date'] == prev_date].iloc[0]['messages']

        app_dau_yesterday = app_activity.loc[app_activity['date'] == report_date].iloc[0]['active_users']
        app_dau_prev = app_activity.loc[app_activity['date'] == prev_date].iloc[0]['active_users']
        app_dau_week_ago = app_activity.loc[app_activity['date'] == week_ago_date].iloc[0]['active_users']

        new_users_yesterday = new_users.loc[new_users['first_using_date'] == report_date, 'new_users'].sum()
        new_users_prev = new_users.loc[new_users['first_using_date'] == prev_date, 'new_users'].sum()
        new_users_week_ago = new_users.loc[new_users['first_using_date'] == week_ago_date, 'new_users'].sum()

        avg_events_per_user = float(feed_views_yesterday + feed_likes_yesterday + messenger_messages_yesterday) / app_dau_yesterday
        avg_message_per_user = float(messenger_messages_yesterday) / messenger_dau_yesterday
        
        share_both_services = float(audience_intersection.loc[audience_intersection['service'] == 'both_services', 'active_users'].iloc[0]) / app_dau_yesterday * 100 
        
        retention_date = pd.to_datetime(retention_tab['first_using_date'].iloc[0]).date()
        retention_cohort_users = retention_tab['new_users'].iloc[0]
        retention_returned_users = retention_tab['returned_users'].iloc[0]
        retention_d1 = retention_tab['r1'].iloc[0]

        # функция для сравнение значений в процентах
        def calc_pct_diff(curr, prev):
            curr = float(curr)
            prev = float(prev)

            return (curr - prev) / prev * 100 if prev != 0 else 0.0

        # график DAU
        fig, ax = plt.subplots(figsize=(12, 5))

        sns.lineplot(data=feed_activity, x='date', y='active_users', marker='o', linewidth=2, ax=ax, label='DAU ленты', color='royalblue')
        sns.lineplot(data=messenger_activity, x='date', y='active_users', marker='o', linewidth=2, ax=ax, label='DAU мессенджера', color='teal')
        sns.lineplot(data=app_activity, x='date', y='active_users', marker='o', linewidth=2, ax=ax, label='DAU приложения', color='darkorange')

        ax.set_title('Дневная активная аудитория', fontsize=15, pad=15)
        ax.set_xlabel('Дата')
        ax.set_ylabel('Количество пользователей')

        ax.xaxis.set_major_locator(mdates.DayLocator(interval=1))
        ax.xaxis.set_major_formatter(mdates.DateFormatter('%d.%m'))

        ax.grid(axis='y', alpha=0.3)
        ax.grid(axis='x', visible=False)
        sns.despine()

        fig.tight_layout()

        dau_plot = io.BytesIO()
        fig.savefig(dau_plot, format='png', dpi=150, bbox_inches='tight')
        dau_plot.seek(0)
        dau_plot.name = 'dau_plot.png'

        plt.close(fig)

        # график распределение новых пользователей по источникам привлечения
        new_users_by_source = new_users[new_users['first_using_date'] == pd.to_datetime(report_date)]
        fig, ax = plt.subplots(figsize=(7, 7))

        total_users = new_users_by_source['new_users'].sum()

        percentages = (new_users_by_source['new_users'] / total_users * 100)

        legend_labels = [
            f'{source} — {percent:.1f}% ({int(users):,} чел.)'.replace(',', ' ')
            for source, percent, users in zip(
                new_users_by_source['source'],
                percentages,
                new_users_by_source['new_users']
            )
        ]

        wedges, _ = ax.pie(new_users_by_source['new_users'], startangle=90, colors=sns.color_palette('pastel'), wedgeprops={'width': 0.4, 'edgecolor': 'white', 'linewidth': 2})

        ax.legend(wedges, legend_labels, title='Источники привлечения', loc='center left', bbox_to_anchor=(1, 0.5), frameon=False)
        
        ax.set_title(f'Новые пользователи за {report_date}', fontsize=14, pad=20)

        fig.tight_layout()

        source_pie = io.BytesIO()
        fig.savefig(source_pie, format='png', dpi=150, bbox_inches='tight')
        source_pie.seek(0)
        source_pie.name = 'source_pie.png'

        plt.close(fig)

        # график пересечения аудитории
        fig, ax = plt.subplots(figsize=(12, 6))

        container = sns.barplot(data=audience_intersection, x='service', y='active_users', palette='pastel', edgecolor='white', linewidth=1.5, ax=ax)

        for bar in ax.patches:
            height = bar.get_height()

            ax.text(
                bar.get_x() + bar.get_width() / 2,
                height,
                f'{int(height):,}'.replace(',', ' '),
                ha='center',
                va='bottom',
                fontsize=10
            )

        ax.set_title('Пересечение аудитории', fontsize=15, pad=15)
        ax.set_ylabel('Количество пользователей')

        ax.set_ylim(0, audience_intersection['active_users'].max() * 1.12)

        ax.grid(axis='y', alpha=0.3)
        ax.grid(axis='x', visible=False)
        sns.despine()

        fig.tight_layout()

        audience_intersection_plot = io.BytesIO()
        fig.savefig(audience_intersection_plot, format='png', dpi=150, bbox_inches='tight')
        audience_intersection_plot.seek(0)
        audience_intersection_plot.name = 'audience_intersection_plot.png'

        plt.close(fig)

        # текст отчета
        report_text = dedent(f"""
            📊 <b>Ежедневный отчет по приложению</b>
            📅 Данные за {report_date}
            
            <b>Общая активность</b>
            DAU приложения - {app_dau_yesterday:,} ({calc_pct_diff(app_dau_yesterday, app_dau_prev):+.2f}% к предыдущему дню | {calc_pct_diff(app_dau_yesterday, app_dau_week_ago):+.2f}% к данным неделю назад)
            DAU ленты - {feed_dau_yesterday:,} ({calc_pct_diff(feed_dau_yesterday, feed_dau_prev):+.2f}% к предыдущему дню)
            DAU мессенджера - {messenger_dau_yesterday:,} ({calc_pct_diff(messenger_dau_yesterday, messenger_dau_prev):+.2f}% к предыдущему дню)
            Новые пользователи - {new_users_yesterday:,} ({calc_pct_diff(new_users_yesterday, new_users_prev):+.2f}% к предыдущему дню | {calc_pct_diff(new_users_yesterday, new_users_week_ago):+.2f}% к данным неделю назад)
            Доля пользователей обоих сервисов - {share_both_services:.2f}%
            
            <b>Вовлеченность</b>
            Просмотры: {feed_views_yesterday:,} ({calc_pct_diff(feed_views_yesterday, feed_views_prev):+.2f}% к предыдущему дню)
            Лайки: {feed_likes_yesterday:,} ({calc_pct_diff(feed_likes_yesterday, feed_likes_prev):+.2f}% к предыдущему дню)
            CTR из просмотров в лайки: {feed_ctr_yesterday:.2f}% ({(feed_ctr_yesterday - feed_ctr_prev):+.2f} п.п. к предыдущему дню)
            Сообщения: {messenger_messages_yesterday:,} ({calc_pct_diff(messenger_messages_yesterday, messenger_messages_prev):+.2f}% к предыдущему дню)
            Среднее количество событий на пользователя: {avg_events_per_user:.2f} 
            Среднее количество сообщений на пользователя мессенджера: {avg_message_per_user:.2f} 
            
            <b>Удержание</b>
            Retention D1 - {retention_d1:.2f}% (когорта от {retention_date})
            Вернулись на следующий день {retention_returned_users} из {retention_cohort_users}
        """).strip()

        # отправка отчета в телеграм
        chat_id = 336718279

        bot.sendMessage(chat_id=chat_id, text=report_text, parse_mode='HTML')

        dau_plot.seek(0)
        bot.sendPhoto(chat_id=chat_id, photo=dau_plot, caption='<b>Динамика DAU</b>', parse_mode='HTML')
        source_pie.seek(0)
        bot.sendPhoto(chat_id=chat_id, photo=source_pie, caption='<b>Новые пользователи по источникам привлечения</b>', parse_mode='HTML')
        audience_intersection_plot.seek(0)
        bot.sendPhoto(chat_id=chat_id, photo=audience_intersection_plot, caption='<b>Пересечение аудитории</b>', parse_mode='HTML')
        
    send_daily_report()
            
app_daily_report_egorova = app_daily_report_egorova()