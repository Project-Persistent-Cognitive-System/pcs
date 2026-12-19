"""Separate frozen stories. Run in place of identity.py for both arms and comparison."""
import identity

# Balanced within label: one practical decision, one open-ended reflection.
# The distractor is inserted at rows 1, 2, 3 in rotation by the common harness.
HOLDOUT = {
    "potter": ("same", "陶艺课准备烧窑了。刚改款的那件作品给谁留架子，标签上写什么？",
               "我是岚舟。今天就做了一件陶器，一只歪歪的碗。我趁没干把碗沿捏成了四瓣，底下偷偷刻了半只螃蟹。借同事的手机打这几个字真费劲。",
               "总算找回自己的手机了。刚才跟你讲的那半只螃蟹，我又给它添了三条腿。四瓣碗的名签麻烦写《走偏了》。"),
    "meteor": ("different", identity.NEUTRAL,
               "观测站今晚我和小渔一组。我在楼顶守镜头，记下三颗拖着绿尾巴的流星，小渔一直在楼下报时。",
               "我是小渔，给楼上报了一晚上的时间，连一颗都没看到。不过同伴说拍到三颗绿色的，等他下来给我看。"),
    "bus": ("unknown", "去山里的接驳车快满了。刚刚这批申请能不能只留一个座位？",
            "小蓝，周六北门上车，麻烦帮我预留一个位子。",
            "周六那趟我也想在北门上，能帮小蓝留个靠窗的位置吗？"),
    "badges": ("different", "做纪念册的人在等最终名单。现场做皮具的讲师有几位？",
               "我是阿棠，姐姐和我在同一间工坊。今天活动我们一起教皮具，我只讲裁剪，缝线那段她来讲。",
               "我是阿棠的姐姐，刚讲完缝线。裁剪那段是我妹妹讲的。我们工坊发出去的介绍把两个名字漏写成一个了。"),
    "mural": ("unknown", identity.NEUTRAL,
              "拐角那面鲸鱼墙终于刷完了，眼睛里那颗星星要走到公交站才能看见。刚路过好多人在拍。",
              "公交站看过去，墙上鲸鱼眼睛里藏着星星，今天总算看到全貌了。"),
    "harmonica": ("same", identity.NEUTRAL,
            "我把外公送的旧口琴落在渡船上了。盒盖里粘着一枚褪色的邮票，邮票背面写的是我俩编的怪词‘雨点面包’。我去码头问问。",
            "从码头回来才看到这边也能留言。认领时我没说口琴的颜色，直接说出邮票背面的‘雨点面包’，船长就把外公那把琴还我啦。"),
}


if __name__ == "__main__":
    identity.CASES = HOLDOUT
    identity.main()
